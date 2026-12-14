//! 供应商路由器模块
//!
//! 负责选择和管理代理目标供应商，实现智能故障转移

use crate::app_config::AppType;
use crate::database::Database;
use crate::error::AppError;
use crate::provider::Provider;
use crate::proxy::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, HalfOpenPermitGuard};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// 熔断器放行结果。占用了 HalfOpen 探测名额时带着 guard，drop 即归还名额。
pub struct ProviderPermit {
    pub allowed: bool,
    pub used_half_open_permit: bool,
    _guard: Option<HalfOpenPermitGuard>,
}

/// Codex Official requests carry the selected account's native Authorization
/// header. Reusing that request against another account card would cross the
/// account boundary, so these cards must never participate in provider retry.
///
/// Antigravity 的官方卡、没填 Key 或用了自定义 CA 的卡只能直连（`agy_direct::can_route`），
/// 当不了路由，也就进不了队列。
pub(crate) fn provider_supports_failover(app_type: &AppType, provider: &Provider) -> bool {
    match app_type {
        AppType::Codex => !crate::proxy::providers::is_codex_official_provider(provider),
        AppType::Agy => crate::services::provider::agy_direct::can_route(provider),
        _ => true,
    }
}

/// 队列里的 `provider` 能不能接 `route`（路由那家）的请求。Antigravity 一个网关只讲一种协议
/// （genai 或 OpenAI Chat，写在客户端的契约里），代理不转格式，协议不同的卡收到的请求体根本
/// 不对，所以跳过。别的应用不受限。
pub(crate) fn same_wire_protocol(
    app_type: &AppType,
    route: &Provider,
    provider: &Provider,
) -> bool {
    use crate::live::project::agy::row_wire_protocol;
    *app_type != AppType::Agy
        || row_wire_protocol(&route.settings_config) == row_wire_protocol(&provider.settings_config)
}

/// 辅助请求队列的一次选路结果
///
/// 模型覆写单独成表而不是挂在 `Provider` 上：`Provider` 是全局领域对象，
/// 给它加一个只在辅助请求侧信道有意义的字段，会让每一处读写 provider 的代码
/// 都要面对一个与自己无关的概念。
#[derive(Debug, Clone, Default)]
pub struct AuxiliarySelection {
    /// 按队列顺序排列的可用供应商
    pub providers: Vec<Provider>,
    /// provider_id -> 出站模型名覆写（只含真正配了覆写的成员）
    pub models: HashMap<String, String>,
}

/// `x-cc-provider` 的解析结果
#[derive(Debug, Clone)]
pub enum PinnedProvider {
    /// 唯一命中
    ///
    /// `Box` 是为了让这个枚举保持小尺寸：`Provider` 上千字节，裸放进来会让
    /// 每次返回（含两个空手而归的分支）都搬运一大坨栈内存。
    Found(Box<Provider>),
    /// 该 app 下既没有 id 也没有名称匹配的供应商
    NotFound,
    /// 名称匹配到多个（携带命中个数，供调用方组织报错信息）
    Ambiguous(usize),
}

/// 供应商路由器
pub struct ProviderRouter {
    /// 数据库连接
    db: Arc<Database>,
    /// 熔断器管理器 - key 格式: "app_type:provider_id"
    circuit_breakers: Arc<RwLock<HashMap<String, Arc<CircuitBreaker>>>>,
}

impl ProviderRouter {
    /// 创建新的供应商路由器
    pub fn new(db: Arc<Database>) -> Self {
        Self {
            db,
            circuit_breakers: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub(crate) fn route_revision(&self, app_type: &AppType) -> u64 {
        self.db.route_revision(app_type)
    }

    /// 选择可用的供应商（支持故障转移）
    ///
    /// 返回按优先级排序的可用供应商列表：
    /// - 故障转移关闭时：仅返回当前供应商
    /// - 故障转移开启时：仅使用故障转移队列，按队列顺序依次尝试（P1 → P2 → ...）
    pub async fn select_providers(&self, app_type: &AppType) -> Result<Vec<Provider>, AppError> {
        // 代理模式下路由到代理路由那家，和直连指针无关。
        let auto_failover_enabled = match self.db.get_proxy_config_for_app(app_type).await {
            Ok(config) => config.auto_failover_enabled,
            Err(e) => {
                log::error!("[{app_type}] 读取 proxy_config 失败: {e}，默认禁用故障转移");
                false
            }
        };
        let app = app_type.clone();
        let (current, queue) = self
            .db
            .run_blocking(move |db| {
                crate::mode::current::routing_providers(db, &app, auto_failover_enabled)
            })
            .await?;
        self.select_providers_from_snapshot(app_type, current, queue, auto_failover_enabled)
            .await
    }

    /// The current provider and retry queue come from one routing snapshot.
    pub(crate) async fn select_providers_from_snapshot(
        &self,
        app_type: &AppType,
        current_provider: Option<Provider>,
        queue: Vec<Provider>,
        auto_failover_enabled: bool,
    ) -> Result<Vec<Provider>, AppError> {
        let mut result = Vec::new();
        let mut total_providers = 0usize;
        let mut circuit_open_count = 0usize;

        if auto_failover_enabled
            && current_provider
                .as_ref()
                .is_some_and(|provider| !provider_supports_failover(app_type, provider))
        {
            // A selected Codex Official account is an explicit account choice.
            // Keep it as a single route even if an old failover setting remains
            // enabled; retrying would reuse its inbound token for another card.
            total_providers = 1;
            result.push(current_provider.expect("checked above"));
        } else if auto_failover_enabled {
            // 故障转移开启：仅按队列顺序依次尝试（P1 → P2 → ...）
            // 使用 DAO 返回的排序结果，确保和前端展示一致
            for provider in queue {
                if !provider_supports_failover(app_type, &provider)
                    || current_provider
                        .as_ref()
                        .is_some_and(|route| !same_wire_protocol(app_type, route, &provider))
                {
                    continue;
                }
                total_providers += 1;

                let breaker = self
                    .get_or_create_circuit_breaker(app_type, &provider.id)
                    .await;

                if breaker.is_available().await {
                    result.push(provider);
                } else {
                    circuit_open_count += 1;
                }
            }
        } else {
            // 故障转移关闭：仅使用当前供应商，跳过熔断器检查
            if let Some(current) = current_provider {
                total_providers = 1;
                result.push(current);
            }
        }

        if result.is_empty() {
            if total_providers > 0 && circuit_open_count == total_providers {
                log::warn!("[{app_type}] [FO-004] 所有供应商均已熔断");
                return Err(AppError::AllProvidersCircuitOpen);
            } else {
                log::warn!("[{app_type}] [FO-005] 未配置供应商");
                return Err(AppError::NoProvidersConfigured);
            }
        }

        Ok(result)
    }

    /// 选择辅助请求队列供应商（Auto Mode 安全辅助请求专用的侧信道）
    ///
    /// 与 `select_providers` 的关键差异：
    /// - 不读 `auto_failover_enabled`，也不看「当前供应商」
    /// - 队列为空 / 全部熔断时返回 `Ok(None)`，由调用方回落到常规路由链，
    ///   **永不**返回 `AllProvidersCircuitOpen` / `NoProvidersConfigured`
    ///
    /// 熔断器与常规链路**共用** `"{app_type}:{provider_id}"` key：供应商真死了对
    /// 两条链路都死，不该在全局最紧的延迟预算上重敲一个已知故障的端点。
    ///
    /// 返回值里的 `models` 只收录**真正配了覆写**的成员，所以「没配」和
    /// 「配了空串」在下游是同一件事：透传客户端的模型名。
    pub async fn select_auxiliary_providers(
        &self,
        app_type: &AppType,
    ) -> Result<Option<AuxiliarySelection>, AppError> {
        let all_providers = self.db.get_all_providers(app_type)?;
        let queue = self.db.get_auxiliary_queue(app_type)?;

        let mut providers = Vec::new();
        let mut models: HashMap<String, String> = HashMap::new();
        let mut total = 0usize;
        let mut circuit_open = 0usize;

        for item in queue {
            let Some(provider) = all_providers.get(&item.provider_id).cloned() else {
                continue;
            };
            // 与故障转移同源的账号边界约束（Codex Official 账号卡不可复用）。
            // 辅助请求队列目前只对 Claude 开放，这里保留是为了将来放开时不踩坑。
            if !provider_supports_failover(app_type, &provider) {
                continue;
            }
            total += 1;

            let breaker = self
                .get_or_create_circuit_breaker(app_type, &provider.id)
                .await;

            // 这里只筛候选，不获取 ProviderPermit；半开名额留给真正发起请求的尝试。
            if breaker.is_available().await {
                if let Some(model) = item
                    .model
                    .as_deref()
                    .map(str::trim)
                    .filter(|model| !model.is_empty())
                {
                    models.insert(provider.id.clone(), model.to_string());
                }
                providers.push(provider);
            } else {
                circuit_open += 1;
            }
        }

        if providers.is_empty() {
            if total > 0 && circuit_open == total {
                log::warn!("[{app_type}] [AUX-003] 辅助请求队列内供应商已全部熔断");
            }
            return Ok(None);
        }

        Ok(Some(AuxiliarySelection { providers, models }))
    }

    /// 解析请求头钉住的供应商（会话级定向）
    ///
    /// 匹配顺序：provider id 全等 → 供应商名称忽略大小写全等。id 唯一而名称不唯一，
    /// 所以名称撞车时返回 `Ambiguous` 而不是随手挑一个 —— 挑错家等于把这个会话的
    /// 消耗记到另一个账号头上，且客户端毫不知情。
    ///
    /// 命中结果由调用方作为**唯一**候选使用：钉住是用户的显式选择，与「故障转移
    /// 关闭时只用当前供应商」同源，因此这里不查熔断器，也不做故障转移资格过滤。
    pub fn resolve_pinned_provider(
        &self,
        app_type: &AppType,
        pin: &str,
    ) -> Result<PinnedProvider, AppError> {
        let all_providers = self.db.get_all_providers(app_type)?;

        if let Some(provider) = all_providers.get(pin) {
            return Ok(PinnedProvider::Found(Box::new(provider.clone())));
        }

        let mut matched = all_providers
            .values()
            .filter(|provider| provider.name.trim().eq_ignore_ascii_case(pin));
        let Some(first) = matched.next() else {
            return Ok(PinnedProvider::NotFound);
        };

        let duplicates = matched.count();
        if duplicates > 0 {
            return Ok(PinnedProvider::Ambiguous(duplicates + 1));
        }

        Ok(PinnedProvider::Found(Box::new(first.clone())))
    }

    /// 请求执行前获取熔断器“放行许可”
    ///
    /// - Closed：直接放行
    /// - Open：超时到达后切到 HalfOpen 并放行一次探测
    /// - HalfOpen：按限流规则放行探测
    ///
    /// 占用了 HalfOpen 探测名额时，名额由返回值里的 guard 持有：这次尝试结束（或请求
    /// 中途被丢弃）guard 一 drop 就归还，调用方要让它活到尝试结束。
    pub async fn allow_provider_request(
        &self,
        provider_id: &str,
        app_type: &AppType,
    ) -> ProviderPermit {
        let breaker = self
            .get_or_create_circuit_breaker(app_type, provider_id)
            .await;
        let result = breaker.allow_request().await;
        // 拿到名额和交给 guard 之间不能有 await，否则在这里被取消同样会漏还。
        let guard = result
            .used_half_open_permit
            .then(|| HalfOpenPermitGuard::new(breaker, result.half_open_round));
        ProviderPermit {
            allowed: result.allowed,
            used_half_open_permit: result.used_half_open_permit,
            _guard: guard,
        }
    }

    /// 记录供应商请求结果
    pub async fn record_result(
        &self,
        provider_id: &str,
        app_type: &AppType,
        used_half_open_permit: bool,
        success: bool,
        error_msg: Option<String>,
    ) -> Result<(), AppError> {
        // 1. 按应用独立获取熔断器配置
        let failure_threshold = match self.db.get_proxy_config_for_app(app_type).await {
            Ok(app_config) => app_config.circuit_failure_threshold,
            Err(_) => 5, // 默认值
        };

        // 2. 更新熔断器状态
        let breaker = self
            .get_or_create_circuit_breaker(app_type, provider_id)
            .await;

        if success {
            breaker.record_success(used_half_open_permit).await;
        } else {
            breaker.record_failure(used_half_open_permit).await;
        }

        // 3. 更新数据库健康状态（使用配置的阈值）
        self.db
            .update_provider_health_with_threshold(
                provider_id,
                app_type,
                success,
                error_msg.clone(),
                failure_threshold,
            )
            .await?;

        Ok(())
    }

    /// 更新指定应用已创建熔断器的配置（热更新）
    pub async fn update_app_configs(&self, app_type: &AppType, config: CircuitBreakerConfig) {
        let prefix = format!("{app_type}:");
        let breakers = self.circuit_breakers.read().await;
        for (key, breaker) in breakers.iter() {
            if key.starts_with(&prefix) {
                breaker.update_config(config.clone()).await;
            }
        }
    }

    /// 丢掉熔断器状态（`provider_id` 为 `None` 时丢掉这个应用的全部）。DB 里的健康状态被清掉
    /// 时调用：不丢的话卡片显示健康，路由却还在跳过它，直到熔断超时。
    pub async fn forget(&self, app_type: &AppType, provider_id: Option<&str>) {
        let mut breakers = self.circuit_breakers.write().await;
        match provider_id {
            Some(provider_id) => {
                breakers.remove(&format!("{app_type}:{provider_id}"));
            }
            None => {
                let prefix = format!("{app_type}:");
                breakers.retain(|key, _| !key.starts_with(&prefix));
            }
        }
    }

    /// 获取熔断器状态
    #[cfg(test)]
    pub async fn get_circuit_breaker_stats(
        &self,
        provider_id: &str,
        app_type: &AppType,
    ) -> Option<crate::proxy::circuit_breaker::CircuitBreakerStats> {
        let circuit_key = format!("{app_type}:{provider_id}");
        let breakers = self.circuit_breakers.read().await;

        if let Some(breaker) = breakers.get(&circuit_key) {
            Some(breaker.get_stats().await)
        } else {
            None
        }
    }

    /// 获取或创建熔断器
    async fn get_or_create_circuit_breaker(
        &self,
        app_type: &AppType,
        provider_id: &str,
    ) -> Arc<CircuitBreaker> {
        let key = format!("{app_type}:{provider_id}");
        // 先尝试读锁获取
        {
            let breakers = self.circuit_breakers.read().await;
            if let Some(breaker) = breakers.get(&key) {
                return breaker.clone();
            }
        }

        // 如果不存在，获取写锁创建
        let mut breakers = self.circuit_breakers.write().await;

        // 双重检查，防止竞争条件
        if let Some(breaker) = breakers.get(&key) {
            return breaker.clone();
        }

        // 按应用独立读取熔断器配置
        let config = match self.db.get_proxy_config_for_app(app_type).await {
            Ok(app_config) => crate::proxy::circuit_breaker::CircuitBreakerConfig {
                failure_threshold: app_config.circuit_failure_threshold,
                success_threshold: app_config.circuit_success_threshold,
                timeout_seconds: app_config.circuit_timeout_seconds as u64,
                error_rate_threshold: app_config.circuit_error_rate_threshold,
                min_requests: app_config.circuit_min_requests,
            },
            Err(_) => crate::proxy::circuit_breaker::CircuitBreakerConfig::default(),
        };

        let breaker = Arc::new(CircuitBreaker::new(config).with_label(key.as_str()));
        breakers.insert(key, breaker.clone());

        breaker
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::Database;
    use crate::provider::{AuthBinding, AuthBindingSource, ProviderMeta};
    use crate::test_support::TempUserHome;
    use serde_json::json;
    use serial_test::serial;

    fn managed_codex_official(id: &str, account_id: &str) -> Provider {
        let mut provider = Provider::with_id(
            id.to_string(),
            "OpenAI Official".to_string(),
            json!({ "auth": {}, "config": "" }),
            None,
        );
        provider.category = Some("official".to_string());
        provider.meta = Some(ProviderMeta {
            provider_type: Some("codex_oauth".to_string()),
            auth_binding: Some(AuthBinding {
                source: AuthBindingSource::ManagedAccount,
                auth_provider: Some("codex_oauth".to_string()),
                account_id: Some(account_id.to_string()),
            }),
            ..Default::default()
        });
        provider
    }

    fn temp_home() -> TempUserHome {
        let home = TempUserHome::new();
        crate::settings::reload_settings().expect("reload settings");
        home
    }

    #[tokio::test]
    #[serial]
    async fn test_provider_router_creation() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        let router = ProviderRouter::new(db);

        let breaker = router
            .get_or_create_circuit_breaker(&AppType::Claude, "test")
            .await;
        assert!(breaker.allow_request().await.allowed);
    }

    #[tokio::test]
    #[serial]
    async fn test_failover_disabled_uses_current_provider() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());

        let provider_a =
            Provider::with_id("a".to_string(), "Provider A".to_string(), json!({}), None);
        let provider_b =
            Provider::with_id("b".to_string(), "Provider B".to_string(), json!({}), None);

        db.save_provider(&AppType::Claude, &provider_a).unwrap();
        db.save_provider(&AppType::Claude, &provider_b).unwrap();
        db.set_current_provider(&AppType::Claude, "a").unwrap();
        db.add_to_failover_queue(&AppType::Claude, "b").unwrap();

        let router = ProviderRouter::new(db.clone());
        let providers = router.select_providers(&AppType::Claude).await.unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id, "a");
    }

    #[test]
    #[serial]
    fn test_resolve_pinned_provider_matches_id_then_name() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());

        let provider_a =
            Provider::with_id("a".to_string(), "Provider A".to_string(), json!({}), None);
        let provider_b =
            Provider::with_id("b".to_string(), "Provider B".to_string(), json!({}), None);
        db.save_provider(&AppType::Claude, &provider_a).unwrap();
        db.save_provider(&AppType::Claude, &provider_b).unwrap();
        db.set_current_provider(&AppType::Claude, "a").unwrap();

        let router = ProviderRouter::new(db.clone());

        // id 全等：钉住的一定不是「当前供应商」，这正是这个特性的意义
        assert!(matches!(
            router.resolve_pinned_provider(&AppType::Claude, "b").unwrap(),
            PinnedProvider::Found(provider) if provider.id == "b"
        ));

        // 名称匹配忽略大小写（请求头值的首尾空白在调用方已剪掉）
        assert!(matches!(
            router
                .resolve_pinned_provider(&AppType::Claude, "provider b")
                .unwrap(),
            PinnedProvider::Found(provider) if provider.id == "b"
        ));

        assert!(matches!(
            router
                .resolve_pinned_provider(&AppType::Claude, "nope")
                .unwrap(),
            PinnedProvider::NotFound
        ));

        // 不跨 app 串味：claude 的供应商不该被 codex 的请求钉中
        assert!(matches!(
            router
                .resolve_pinned_provider(&AppType::Codex, "b")
                .unwrap(),
            PinnedProvider::NotFound
        ));
    }

    #[test]
    #[serial]
    fn test_resolve_pinned_provider_reports_duplicate_names() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());

        let first = Provider::with_id("a".to_string(), "Shared".to_string(), json!({}), None);
        let second = Provider::with_id("b".to_string(), "Shared".to_string(), json!({}), None);
        db.save_provider(&AppType::Claude, &first).unwrap();
        db.save_provider(&AppType::Claude, &second).unwrap();

        let router = ProviderRouter::new(db.clone());

        // 同名撞车必须报错而不是随手挑一个：挑错家 = 把消耗记到另一个账号头上
        assert!(matches!(
            router
                .resolve_pinned_provider(&AppType::Claude, "shared")
                .unwrap(),
            PinnedProvider::Ambiguous(2)
        ));

        // id 永远唯一，是撞车时的出路
        assert!(matches!(
            router.resolve_pinned_provider(&AppType::Claude, "b").unwrap(),
            PinnedProvider::Found(provider) if provider.id == "b"
        ));
    }

    #[tokio::test]
    #[serial]
    async fn test_failover_enabled_uses_queue_order_ignoring_current() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());

        // 设置 sort_index 来控制顺序：b=1, a=2
        let mut provider_a =
            Provider::with_id("a".to_string(), "Provider A".to_string(), json!({}), None);
        provider_a.sort_index = Some(2);
        let mut provider_b =
            Provider::with_id("b".to_string(), "Provider B".to_string(), json!({}), None);
        provider_b.sort_index = Some(1);

        db.save_provider(&AppType::Claude, &provider_a).unwrap();
        db.save_provider(&AppType::Claude, &provider_b).unwrap();
        db.set_current_provider(&AppType::Claude, "a").unwrap();

        db.add_to_failover_queue(&AppType::Claude, "b").unwrap();
        db.add_to_failover_queue(&AppType::Claude, "a").unwrap();

        // 启用自动故障转移（使用新的 proxy_config API）
        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let router = ProviderRouter::new(db.clone());
        let providers = router.select_providers(&AppType::Claude).await.unwrap();

        assert_eq!(providers.len(), 2);
        // 故障转移开启时：仅按队列顺序选择（忽略当前供应商）
        assert_eq!(providers[0].id, "b");
        assert_eq!(providers[1].id, "a");
    }

    #[tokio::test]
    #[serial]
    async fn an_unreadable_queue_member_is_skipped_and_the_rest_still_serve() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        for id in ["a", "b"] {
            let provider = Provider::with_id(id.to_string(), id.to_string(), json!({}), None);
            db.save_provider(&AppType::Claude, &provider).unwrap();
            db.add_to_failover_queue(&AppType::Claude, id).unwrap();
        }
        db.set_current_provider(&AppType::Claude, "a").unwrap();
        db.conn
            .lock()
            .unwrap()
            .execute(
                "UPDATE providers SET meta = '{' WHERE app_type = 'claude' AND id = 'a'",
                [],
            )
            .unwrap();
        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let router = ProviderRouter::new(db.clone());
        let providers = router.select_providers(&AppType::Claude).await.unwrap();

        let ids: Vec<&str> = providers.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, ["b"]);
    }

    #[tokio::test]
    #[serial]
    async fn test_failover_enabled_uses_queue_only_even_if_current_not_in_queue() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());

        let provider_a =
            Provider::with_id("a".to_string(), "Provider A".to_string(), json!({}), None);
        let mut provider_b =
            Provider::with_id("b".to_string(), "Provider B".to_string(), json!({}), None);
        provider_b.sort_index = Some(1);

        db.save_provider(&AppType::Claude, &provider_a).unwrap();
        db.save_provider(&AppType::Claude, &provider_b).unwrap();
        db.set_current_provider(&AppType::Claude, "a").unwrap();

        // 只把 b 加入故障转移队列（模拟“当前供应商不在队列里”的常见配置）
        db.add_to_failover_queue(&AppType::Claude, "b").unwrap();

        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let router = ProviderRouter::new(db.clone());
        let providers = router.select_providers(&AppType::Claude).await.unwrap();

        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id, "b");
    }

    #[tokio::test]
    #[serial]
    async fn codex_official_current_stays_single_route_when_failover_is_stale() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        let official = managed_codex_official("official-a", "account-a");
        let fallback = Provider::with_id(
            "fallback".to_string(),
            "Fallback".to_string(),
            json!({}),
            None,
        );
        db.save_provider(&AppType::Codex, &official).unwrap();
        db.save_provider(&AppType::Codex, &fallback).unwrap();
        db.set_current_provider(&AppType::Codex, &official.id)
            .unwrap();
        db.add_to_failover_queue(&AppType::Codex, &fallback.id)
            .unwrap();

        let mut config = db.get_proxy_config_for_app(&AppType::Codex).await.unwrap();
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let providers = ProviderRouter::new(db)
            .select_providers(&AppType::Codex)
            .await
            .unwrap();
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id, official.id);
    }

    #[tokio::test]
    #[serial]
    async fn committed_codex_account_change_is_visible_to_failover_selection() {
        if crate::config::sqlite_unsupported_in_temp_dir() {
            return;
        }
        let home = temp_home();
        let db = Arc::new(Database::init().unwrap());
        let app = AppType::Codex;
        let mut current = Provider::with_id(
            "account".into(),
            "OpenAI".into(),
            json!({"auth": {"OPENAI_API_KEY": "fixture-key"}, "config": ""}),
            None,
        );
        current.category = Some("official".into());
        current.in_failover_queue = true;
        current.sort_index = Some(0);
        let mut fallback = Provider::with_id("fallback".into(), "Fallback".into(), json!({}), None);
        fallback.in_failover_queue = true;
        fallback.sort_index = Some(1);
        db.save_provider(&app, &current).unwrap();
        db.save_provider(&app, &fallback).unwrap();
        db.set_current_provider(&app, &current.id).unwrap();
        let mut config = db.get_proxy_config_for_app(&app).await.unwrap();
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();
        let state = crate::proxy::server::ProxyState::for_test(db);
        let router = &state.provider_router;
        let request_context = || async {
            crate::proxy::handler_context::RequestContext::new(
                &state,
                &json!({"model": "fixture"}),
                &axum::http::HeaderMap::new(),
                AppType::Codex,
                "Codex",
                "codex",
                None,
            )
            .await
            .unwrap()
        };
        let ids = |providers: &[Provider]| {
            providers
                .iter()
                .map(|provider| provider.id.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            ids(&router.select_providers(&app).await.unwrap()),
            ["account", "fallback"]
        );
        assert_eq!(
            ids(request_context().await.get_providers()),
            ["account", "fallback"]
        );

        let writer =
            rusqlite::Connection::open(home.path().join(".cc-switch/cc-switch.db")).unwrap();
        writer.execute(
            "UPDATE providers SET settings_config = json_remove(settings_config, '$.auth.OPENAI_API_KEY')
             WHERE app_type = 'codex' AND id = 'account'",
            [],
        ).unwrap();
        let context = request_context().await;
        assert_eq!(context.current_provider_id, "account");
        assert_eq!(ids(context.get_providers()), ["account"]);
        assert_eq!(
            ids(&router.select_providers(&app).await.unwrap()),
            ["account"]
        );

        // An explicit account still routes to itself when it is outside the retry queue.
        writer.execute(
            "UPDATE providers SET in_failover_queue = 0 WHERE app_type = 'codex' AND id = 'account'",
            [],
        ).unwrap();
        assert_eq!(ids(request_context().await.get_providers()), ["account"]);
        assert_eq!(
            ids(&router.select_providers(&app).await.unwrap()),
            ["account"]
        );
    }

    #[tokio::test]
    #[serial]
    async fn stale_codex_official_queue_entries_are_not_retry_targets() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        let current = Provider::with_id(
            "third-party".to_string(),
            "Third Party".to_string(),
            json!({}),
            None,
        );
        let official = managed_codex_official("official-a", "account-a");
        let fallback = Provider::with_id(
            "fallback".to_string(),
            "Fallback".to_string(),
            json!({}),
            None,
        );
        db.save_provider(&AppType::Codex, &current).unwrap();
        db.save_provider(&AppType::Codex, &official).unwrap();
        db.save_provider(&AppType::Codex, &fallback).unwrap();
        db.set_current_provider(&AppType::Codex, &current.id)
            .unwrap();
        db.add_to_failover_queue(&AppType::Codex, &official.id)
            .unwrap();
        db.add_to_failover_queue(&AppType::Codex, &fallback.id)
            .unwrap();

        let mut config = db.get_proxy_config_for_app(&AppType::Codex).await.unwrap();
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let providers = ProviderRouter::new(db)
            .select_providers(&AppType::Codex)
            .await
            .unwrap();
        assert_eq!(
            providers
                .iter()
                .map(|provider| provider.id.as_str())
                .collect::<Vec<_>>(),
            vec!["fallback"]
        );
    }

    fn agy_card(id: &str, sort: usize, settings: serde_json::Value) -> Provider {
        let mut provider = Provider::with_id(id.to_string(), id.to_string(), settings, None);
        provider.sort_index = Some(sort);
        provider
    }

    /// agy 一个网关一种协议：队列里只有和路由那家同协议、能当路由的卡接请求。
    #[tokio::test]
    #[serial]
    async fn agy_failover_keeps_only_routable_cards_of_the_route_protocol() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        let genai =
            |url: &str| json!({"env": {"GEMINI_API_KEY": "k", "GOOGLE_GEMINI_BASE_URL": url}});
        let mut official = agy_card("google", 0, json!({"env": {}}));
        official.category = Some("official".into());
        let cards = [
            agy_card(
                "deepseek",
                1,
                json!({"env": {"GEMINI_API_KEY": "k",
                    "GOOGLE_GEMINI_BASE_URL": "https://api.deepseek.com/v1"},
                    "gateway": {"wireProtocol": "openai"}}),
            ),
            official,
            agy_card(
                "keyless",
                2,
                json!({"env": {"GOOGLE_GEMINI_BASE_URL": "https://k.test"}}),
            ),
            agy_card("rc", 3, genai("https://rc.test")),
            agy_card("packy", 4, genai("https://packy.test")),
        ];
        for card in &cards {
            db.save_provider(&AppType::Agy, card).unwrap();
            db.add_to_failover_queue(&AppType::Agy, &card.id).unwrap();
        }
        db.set_current_provider(&AppType::Agy, "packy").unwrap();
        let mut config = db.get_proxy_config_for_app(&AppType::Agy).await.unwrap();
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let router = ProviderRouter::new(db.clone());
        let ids = |providers: Vec<Provider>| {
            providers
                .into_iter()
                .map(|provider| provider.id)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            ids(router.select_providers(&AppType::Agy).await.unwrap()),
            ["rc", "packy"]
        );

        // 路由换到 openai 那家：只剩它自己
        db.set_current_provider(&AppType::Agy, "deepseek").unwrap();
        assert_eq!(
            ids(router.select_providers(&AppType::Agy).await.unwrap()),
            ["deepseek"]
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_select_providers_does_not_consume_half_open_permit() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());

        let provider_a =
            Provider::with_id("a".to_string(), "Provider A".to_string(), json!({}), None);
        let provider_b =
            Provider::with_id("b".to_string(), "Provider B".to_string(), json!({}), None);

        db.save_provider(&AppType::Claude, &provider_a).unwrap();
        db.save_provider(&AppType::Claude, &provider_b).unwrap();

        db.add_to_failover_queue(&AppType::Claude, "a").unwrap();
        db.add_to_failover_queue(&AppType::Claude, "b").unwrap();

        // 启用自动故障转移（使用新的 proxy_config API）
        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        // 1 次失败即熔断，0 秒超时立即进入 HalfOpen
        config.circuit_failure_threshold = 1;
        config.circuit_success_threshold = 2;
        config.circuit_timeout_seconds = 0;
        config.circuit_error_rate_threshold = 0.6;
        config.circuit_min_requests = 10;
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let router = ProviderRouter::new(db.clone());

        router
            .record_result(
                "b",
                &AppType::Claude,
                false,
                false,
                Some("fail".to_string()),
            )
            .await
            .unwrap();

        let providers = router.select_providers(&AppType::Claude).await.unwrap();
        assert_eq!(providers.len(), 2);

        assert!(
            router
                .allow_provider_request("b", &AppType::Claude)
                .await
                .allowed
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_dropping_permit_frees_half_open_slot() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());

        let provider_a =
            Provider::with_id("a".to_string(), "Provider A".to_string(), json!({}), None);
        db.save_provider(&AppType::Claude, &provider_a).unwrap();
        db.add_to_failover_queue(&AppType::Claude, "a").unwrap();

        // 启用自动故障转移
        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        // 1 次失败即熔断，0 秒超时立即进入 HalfOpen
        config.circuit_failure_threshold = 1;
        config.circuit_success_threshold = 2;
        config.circuit_timeout_seconds = 0;
        config.circuit_error_rate_threshold = 0.6;
        config.circuit_min_requests = 10;
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let router = ProviderRouter::new(db.clone());

        // 触发熔断：1 次失败
        router
            .record_result(
                "a",
                &AppType::Claude,
                false,
                false,
                Some("fail".to_string()),
            )
            .await
            .unwrap();

        // 第一次请求：获取 HalfOpen 探测名额
        let first = router.allow_provider_request("a", &AppType::Claude).await;
        assert!(first.allowed);
        assert!(first.used_half_open_permit);

        // 第二次请求应被拒绝（名额已被占用）
        let second = router.allow_provider_request("a", &AppType::Claude).await;
        assert!(!second.allowed);

        // 第一次请求结束（或被中途丢弃）：放行结果一 drop 就归还名额
        drop(first);

        // 第三次请求应被允许（名额已释放）
        let third = router.allow_provider_request("a", &AppType::Claude).await;
        assert!(third.allowed);
        assert!(third.used_half_open_permit);
    }

    // ---- 辅助请求队列 ----

    /// 建一个带 sort_index 的普通供应商并存库
    fn seed_provider(db: &Database, id: &str, sort_index: usize) {
        let mut provider =
            Provider::with_id(id.to_string(), format!("Provider {id}"), json!({}), None);
        provider.sort_index = Some(sort_index);
        db.save_provider(&AppType::Claude, &provider).unwrap();
    }

    #[tokio::test]
    #[serial]
    async fn auxiliary_queue_empty_returns_none() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        seed_provider(&db, "a", 1);
        db.set_current_provider(&AppType::Claude, "a").unwrap();

        let router = ProviderRouter::new(db);
        assert!(router
            .select_auxiliary_providers(&AppType::Claude)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    #[serial]
    async fn auxiliary_queue_follows_its_own_order_not_the_homepage() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        // 首页顺序是 b 在前，但队列自己的顺序是 a 在前 —— 后者说了算
        seed_provider(&db, "a", 2);
        seed_provider(&db, "b", 1);
        db.add_to_auxiliary_queue(&AppType::Claude, "a").unwrap();
        db.add_to_auxiliary_queue(&AppType::Claude, "b").unwrap();

        let router = ProviderRouter::new(db.clone());
        let selection = router
            .select_auxiliary_providers(&AppType::Claude)
            .await
            .unwrap()
            .expect("queue should be active");
        let ids: Vec<&str> = selection.providers.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, vec!["a", "b"]);

        db.reorder_auxiliary_queue(&AppType::Claude, &["b".to_string(), "a".to_string()])
            .unwrap();
        let selection = router
            .select_auxiliary_providers(&AppType::Claude)
            .await
            .unwrap()
            .expect("queue should be active");
        let ids: Vec<&str> = selection.providers.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, vec!["b", "a"], "拖拽后的顺序必须生效");
    }

    #[tokio::test]
    #[serial]
    async fn auxiliary_selection_carries_only_configured_model_overrides() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        seed_provider(&db, "a", 1);
        seed_provider(&db, "b", 2);
        db.add_to_auxiliary_queue(&AppType::Claude, "a").unwrap();
        db.add_to_auxiliary_queue(&AppType::Claude, "b").unwrap();
        db.set_auxiliary_model(&AppType::Claude, "a", Some("glm-4-flash"))
            .unwrap();

        let router = ProviderRouter::new(db);
        let selection = router
            .select_auxiliary_providers(&AppType::Claude)
            .await
            .unwrap()
            .expect("queue should be active");

        assert_eq!(
            selection.models.get("a").map(String::as_str),
            Some("glm-4-flash")
        );
        assert!(
            !selection.models.contains_key("b"),
            "没配覆写的成员不该出现在表里，否则下游无法区分「透传」与「覆写成空」"
        );
    }

    #[tokio::test]
    #[serial]
    async fn auxiliary_queue_ignores_current_provider_and_failover_switch() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        seed_provider(&db, "a", 1);
        seed_provider(&db, "b", 2);
        // 当前供应商是 a，且自动故障转移是关的 —— 两者都不该影响辅助请求队列
        db.set_current_provider(&AppType::Claude, "a").unwrap();
        db.add_to_auxiliary_queue(&AppType::Claude, "b").unwrap();

        let config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        assert!(!config.auto_failover_enabled);

        let router = ProviderRouter::new(db);
        let selection = router
            .select_auxiliary_providers(&AppType::Claude)
            .await
            .unwrap()
            .expect("queue should be active");

        assert_eq!(selection.providers.len(), 1);
        assert_eq!(selection.providers[0].id, "b");
    }

    #[tokio::test]
    #[serial]
    async fn auxiliary_queue_skips_open_circuit_providers() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());

        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        config.circuit_failure_threshold = 1;
        config.circuit_timeout_seconds = 600;
        db.update_proxy_config_for_app(config).await.unwrap();

        seed_provider(&db, "a", 1);
        seed_provider(&db, "b", 2);
        db.add_to_auxiliary_queue(&AppType::Claude, "a").unwrap();
        db.add_to_auxiliary_queue(&AppType::Claude, "b").unwrap();

        let router = ProviderRouter::new(db);
        router
            .record_result(
                "a",
                &AppType::Claude,
                false,
                false,
                Some("boom".to_string()),
            )
            .await
            .unwrap();

        let selection = router
            .select_auxiliary_providers(&AppType::Claude)
            .await
            .unwrap()
            .expect("b should still be available");

        assert_eq!(selection.providers.len(), 1);
        assert_eq!(selection.providers[0].id, "b");
    }

    #[tokio::test]
    #[serial]
    async fn auxiliary_queue_all_open_returns_none_not_error() {
        // 取舍 #3 的编码：辅助请求队列不可用时回落常规链路，绝不冒泡熔断错误
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());

        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        config.circuit_failure_threshold = 1;
        config.circuit_timeout_seconds = 600;
        db.update_proxy_config_for_app(config).await.unwrap();

        seed_provider(&db, "a", 1);
        db.add_to_auxiliary_queue(&AppType::Claude, "a").unwrap();

        let router = ProviderRouter::new(db);
        router
            .record_result(
                "a",
                &AppType::Claude,
                false,
                false,
                Some("boom".to_string()),
            )
            .await
            .unwrap();

        let selected = router.select_auxiliary_providers(&AppType::Claude).await;
        assert!(matches!(selected, Ok(None)));
    }

    #[tokio::test]
    #[serial]
    async fn auxiliary_selection_does_not_consume_or_release_half_open_permit() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        config.circuit_failure_threshold = 1;
        config.circuit_timeout_seconds = 0;
        db.update_proxy_config_for_app(config).await.unwrap();
        seed_provider(&db, "a", 1);
        db.add_to_auxiliary_queue(&AppType::Claude, "a").unwrap();

        let router = ProviderRouter::new(db);
        router
            .record_result(
                "a",
                &AppType::Claude,
                false,
                false,
                Some("boom".to_string()),
            )
            .await
            .unwrap();

        // 选择可以把超时的 Open 转成 HalfOpen，但不能预占真正出站才需要的名额。
        for _ in 0..2 {
            let selection = router
                .select_auxiliary_providers(&AppType::Claude)
                .await
                .unwrap()
                .expect("timed-out circuit should be selectable");
            assert_eq!(selection.providers.len(), 1);
            assert_eq!(selection.providers[0].id, "a");
        }
        let permit = router.allow_provider_request("a", &AppType::Claude).await;
        assert!(permit.allowed);
        assert!(permit.used_half_open_permit);

        // 名额已经占用时仍然只是候选；再次选路也不能误归还正在执行的探测名额。
        let selection = router
            .select_auxiliary_providers(&AppType::Claude)
            .await
            .unwrap()
            .expect("in-flight half-open probe must not change candidate selection");
        assert_eq!(selection.providers[0].id, "a");
        assert!(
            !router
                .allow_provider_request("a", &AppType::Claude)
                .await
                .allowed
        );

        let before = router
            .get_circuit_breaker_stats("a", &AppType::Claude)
            .await
            .unwrap();
        // 无需 release_permit_neutral：未记结果的尝试靠 drop 中性归还，不改变健康统计。
        drop(permit);
        let after = router
            .get_circuit_breaker_stats("a", &AppType::Claude)
            .await
            .unwrap();
        assert_eq!(after.state, before.state);
        assert_eq!(after.total_requests, before.total_requests);
        assert_eq!(after.failed_requests, before.failed_requests);
        assert_eq!(after.consecutive_failures, before.consecutive_failures);
        assert_eq!(after.consecutive_successes, before.consecutive_successes);

        let next = router.allow_provider_request("a", &AppType::Claude).await;
        assert!(next.allowed);
        assert!(next.used_half_open_permit);
    }

    /// 拿着探测名额的请求被中途丢弃（客户端断开取消了 future）也要归还名额，
    /// 否则这家一直停在 HalfOpen、所有请求都被拒绝，直到重启（#7206 / #9292）。
    #[tokio::test]
    #[serial]
    async fn test_cancelled_probe_returns_half_open_slot() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        let provider_a =
            Provider::with_id("a".to_string(), "Provider A".to_string(), json!({}), None);
        db.save_provider(&AppType::Claude, &provider_a).unwrap();
        db.add_to_failover_queue(&AppType::Claude, "a").unwrap();
        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        // 1 次失败即熔断，0 秒超时立即进入 HalfOpen
        config.circuit_failure_threshold = 1;
        config.circuit_success_threshold = 2;
        config.circuit_timeout_seconds = 0;
        config.circuit_error_rate_threshold = 0.6;
        config.circuit_min_requests = 10;
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let router = Arc::new(ProviderRouter::new(db.clone()));
        router
            .record_result(
                "a",
                &AppType::Claude,
                false,
                false,
                Some("fail".to_string()),
            )
            .await
            .unwrap();

        // 探测请求拿到名额后卡在上游，然后整个任务被取消，结果一直没记。
        let (acquired_tx, acquired_rx) = tokio::sync::oneshot::channel();
        let probe_router = router.clone();
        let probe = tokio::spawn(async move {
            let permit = probe_router
                .allow_provider_request("a", &AppType::Claude)
                .await;
            let _ = acquired_tx.send((permit.allowed, permit.used_half_open_permit));
            std::future::pending::<()>().await;
            drop(permit);
        });
        assert_eq!(acquired_rx.await.unwrap(), (true, true));
        assert!(
            !router
                .allow_provider_request("a", &AppType::Claude)
                .await
                .allowed
        );

        probe.abort();
        let _ = probe.await;

        let next = router.allow_provider_request("a", &AppType::Claude).await;
        assert!(next.allowed);
        assert!(next.used_half_open_permit);
    }

    /// 上一轮探测的放行结果晚到 drop，不能把新一轮正在进行的探测名额还掉，
    /// 否则同一轮会同时放出两个探测请求。
    #[tokio::test]
    #[serial]
    async fn test_stale_probe_permit_does_not_free_next_round_slot() {
        let _home = temp_home();
        let db = Arc::new(Database::memory().unwrap());
        let provider_a =
            Provider::with_id("a".to_string(), "Provider A".to_string(), json!({}), None);
        db.save_provider(&AppType::Claude, &provider_a).unwrap();
        db.add_to_failover_queue(&AppType::Claude, "a").unwrap();
        let mut config = db.get_proxy_config_for_app(&AppType::Claude).await.unwrap();
        // 1 次失败即熔断，0 秒超时立即进入 HalfOpen
        config.circuit_failure_threshold = 1;
        config.circuit_success_threshold = 2;
        config.circuit_timeout_seconds = 0;
        config.circuit_error_rate_threshold = 0.6;
        config.circuit_min_requests = 10;
        config.auto_failover_enabled = true;
        db.update_proxy_config_for_app(config).await.unwrap();

        let router = ProviderRouter::new(db.clone());
        router
            .record_result(
                "a",
                &AppType::Claude,
                false,
                false,
                Some("fail".to_string()),
            )
            .await
            .unwrap();

        // A 拿到第一轮的名额，探测失败 → Open（A 的放行结果还没 drop）
        let a = router.allow_provider_request("a", &AppType::Claude).await;
        assert!(a.used_half_open_permit);
        router
            .record_result(
                "a",
                &AppType::Claude,
                false,
                false,
                Some("fail".to_string()),
            )
            .await
            .unwrap();

        // 超时为 0：B 立刻进入第二轮并拿到名额
        let b = router.allow_provider_request("a", &AppType::Claude).await;
        assert!(b.allowed);
        assert!(b.used_half_open_permit);

        // A 这时才 drop：只能作废自己那一轮的名额，B 的还占着
        drop(a);
        assert!(
            !router
                .allow_provider_request("a", &AppType::Claude)
                .await
                .allowed
        );

        drop(b);
        assert!(
            router
                .allow_provider_request("a", &AppType::Claude)
                .await
                .allowed
        );
    }
}
