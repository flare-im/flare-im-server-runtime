use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use flare_im_server_runtime::config::{
    ConfigArgs, ConfigError, ConfigTree, Flow, Postgres, Problems, Product, RegistryMode,
    ResourceRef, Secret, ServiceEntry, ServiceSection, Tier, Validate, ValidateContext, collect,
    handle_config_flags,
};
use serde::Deserialize;

static PRODUCT: Product = Product {
    name: "core",
    env_prefix: "FLARE_TEST",
    services: &[
        ServiceEntry {
            key: "conversation",
            discovery_name: "flare-conversation",
            default_port: 50090,
        },
        ServiceEntry {
            key: "push_worker",
            discovery_name: "flare-push-worker",
            default_port: 50094,
        },
    ],
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Conversation {
    #[serde(default)]
    #[allow(dead_code)]
    listen: Option<SocketAddr>,
    postgres: ResourceRef<Postgres>,
    #[serde(default)]
    batch_size: u32,
    #[serde(default = "token_default")]
    token: Secret,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    label: Option<String>,
}

fn token_default() -> Secret {
    Secret::env_default("FLARE_TEST_TOKEN")
}

impl ServiceSection for Conversation {
    const KEY: &'static str = "conversation";
}

impl Validate for Conversation {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.batch_size > 1000 {
            out.push("batch_size", "at most 1000");
        }
        if cx.deployment.tier == Tier::Production && self.tags.is_empty() {
            out.push("tags", "required in production");
        }
    }
}

/// 服务不在目录里的段：`service()` 必须拒绝。
#[derive(Debug, Deserialize)]
struct Stray {}
impl ServiceSection for Stray {
    const KEY: &'static str = "stray";
}
impl Validate for Stray {}

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "flare-config-test-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn file(&self, rel: &str, body: &str) -> PathBuf {
        let path = self.0.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, body).unwrap();
        path
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const BASE: &str = r#"
[resources.postgres.conversation]
url = "env:FLARE_TEST_PG_URL"
"#;

const SERVICE: &str = r#"
[services.conversation]
postgres = "conversation"
"#;

fn args(dir: &Dir) -> ConfigArgs {
    ConfigArgs {
        config: vec![dir.path().to_path_buf()],
        ..Default::default()
    }
}

fn vars(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = vec![
        ("FLARE_TEST_PG_URL".into(), "postgres://u:p@db/x".into()),
        ("FLARE_TEST_TOKEN".into(), "tok".into()),
    ];
    out.extend(pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    out
}

fn load(dir: &Dir, args: ConfigArgs, extra: &[(&str, &str)]) -> Result<ConfigTree, ConfigError> {
    let _ = dir;
    ConfigTree::from_sources(&PRODUCT, &args, vars(extra))
}

fn messages(err: &ConfigError) -> String {
    err.to_string()
}

#[test]
fn seven_layers_apply_in_order() {
    let dir = Dir::new();
    dir.file(
        "base.toml",
        &format!("{BASE}\n[observability.logging]\nlevel = \"base\"\n"),
    );
    dir.file(
        "services/flare-conversation.toml",
        &format!("{SERVICE}batch_size = 1\nlabel = \"service\"\n"),
    );
    dir.file(
        "environments/staging.toml",
        "[services.conversation]\nbatch_size = 2\n[deployment]\ntier = \"staging\"\n",
    );
    dir.file(
        "overrides/local.toml",
        "[services.conversation]\nbatch_size = 3\n",
    );

    let tree = load(
        &dir,
        ConfigArgs {
            env: Some("staging".into()),
            ..args(&dir)
        },
        &[],
    )
    .unwrap();
    let c: Conversation = tree.service().unwrap();
    assert_eq!(c.batch_size, 3, "overrides beat the environment file");
    assert_eq!(c.label.as_deref(), Some("service"));
    assert_eq!(tree.runtime().observability.logging.level, "base");
    assert_eq!(tree.runtime().deployment.environment, "staging");
    assert_eq!(tree.runtime().deployment.tier, Tier::Staging);

    let mut a = ConfigArgs {
        env: Some("staging".into()),
        ..args(&dir)
    };
    let env_wins: Conversation = load(
        &dir,
        a.clone(),
        &[("FLARE_TEST__SERVICES__CONVERSATION__BATCH_SIZE", "4")],
    )
    .unwrap()
    .service()
    .unwrap();
    assert_eq!(env_wins.batch_size, 4, "override variable beats files");
    a.set
        .push(("services.conversation.batch_size".into(), "5".into()));
    let set_wins: Conversation = load(
        &dir,
        a,
        &[("FLARE_TEST__SERVICES__CONVERSATION__BATCH_SIZE", "4")],
    )
    .unwrap()
    .service()
    .unwrap();
    assert_eq!(set_wins.batch_size, 5, "--set beats everything");
}

#[test]
fn arrays_are_replaced_not_appended() {
    let dir = Dir::new();
    dir.file(
        "base.toml",
        &format!("{BASE}{SERVICE}tags = [\"a\", \"b\"]\n"),
    );
    dir.file(
        "environments/prod.toml",
        "[services.conversation]\ntags = [\"c\"]\n",
    );
    let tree = load(
        &dir,
        ConfigArgs {
            env: Some("prod".into()),
            ..args(&dir)
        },
        &[],
    )
    .unwrap();
    assert_eq!(tree.service::<Conversation>().unwrap().tags, vec!["c"]);
    let from_env: Conversation = load(
        &dir,
        args(&dir),
        &[("FLARE_TEST__SERVICES__CONVERSATION__TAGS", "[\"x\",\"y\"]")],
    )
    .unwrap()
    .service()
    .unwrap();
    assert_eq!(from_env.tags, vec!["x", "y"]);
}

#[test]
fn shape_problems_are_reported_together_with_origin() {
    let dir = Dir::new();
    let base = dir.file(
        "base.toml",
        &format!("{BASE}[metrics]\nx = 1\n[resources.mysql.a]\nurl = \"env:A\"\n"),
    );
    dir.file(
        "services/flare-conversaton.toml",
        "[services.conversaton]\nx = 1\n",
    );
    let err = load(&dir, args(&dir), &[]).err().expect("shape problems");
    let text = messages(&err);
    assert_eq!(err.problems.len(), 3, "{text}");
    assert!(
        text.contains("metrics: unknown top-level section"),
        "{text}"
    );
    assert!(
        text.contains("services.conversaton: not in the core service catalog"),
        "{text}"
    );
    assert!(
        text.contains("resources.mysql: unknown field: found `mysql`"),
        "{text}"
    );
    assert!(
        text.contains(&base.display().to_string()),
        "origin names the file: {text}"
    );
}

#[test]
fn unknown_keys_fail_from_files_and_from_variables() {
    let dir = Dir::new();
    dir.file("base.toml", &format!("{BASE}{SERVICE}batch_sze = 1\n"));
    let err = load(&dir, args(&dir), &[])
        .unwrap()
        .service::<Conversation>()
        .unwrap_err();
    assert!(
        messages(&err).contains("unknown field: found `batch_sze`"),
        "{err}"
    );

    let dir = Dir::new();
    dir.file("base.toml", &format!("{BASE}{SERVICE}"));
    let err = load(
        &dir,
        args(&dir),
        &[("FLARE_TEST__SERVICES__CONVERSATION__BATCH_SZIE", "1")],
    )
    .unwrap()
    .service::<Conversation>()
    .unwrap_err();
    let text = messages(&err);
    assert!(
        text.contains("batch_szie")
            && text.contains("env FLARE_TEST__SERVICES__CONVERSATION__BATCH_SZIE"),
        "{text}"
    );

    let err = load(
        &dir,
        args(&dir),
        &[("FLARE_TEST__SERVICES__CONVERSATON__BATCH_SIZE", "1")],
    )
    .err()
    .unwrap();
    assert!(
        messages(&err).contains("services.conversaton: not in the core service catalog"),
        "{err}"
    );
}

#[test]
fn secrets_accept_only_references() {
    let dir = Dir::new();
    dir.file(
        "base.toml",
        &format!("{BASE}{SERVICE}token = \"plain-text\"\n"),
    );
    let err = load(&dir, args(&dir), &[])
        .unwrap()
        .service::<Conversation>()
        .unwrap_err();
    assert!(messages(&err).contains("not a literal value"), "{err}");

    // 覆盖变量也不能直接给值，只能换引用
    let dir = Dir::new();
    dir.file("base.toml", &format!("{BASE}{SERVICE}"));
    let err = load(
        &dir,
        args(&dir),
        &[("FLARE_TEST__SERVICES__CONVERSATION__TOKEN", "plain")],
    )
    .unwrap()
    .service::<Conversation>()
    .unwrap_err();
    assert!(messages(&err).contains("not a literal value"), "{err}");

    let secret_file = dir.file("secret.txt", "from-file\n");
    let reference = format!("file:{}", secret_file.display());
    let c: Conversation = load(
        &dir,
        args(&dir),
        &[("FLARE_TEST__SERVICES__CONVERSATION__TOKEN", &reference)],
    )
    .unwrap()
    .service()
    .unwrap();
    assert_eq!(c.token.expose(), "from-file");
    assert_eq!(format!("{:?}", c.token), format!("<secret {reference}>"));

    let err = load(
        &dir,
        args(&dir),
        &[(
            "FLARE_TEST__SERVICES__CONVERSATION__TOKEN",
            "file:relative.txt",
        )],
    )
    .unwrap()
    .service::<Conversation>()
    .unwrap_err();
    assert!(messages(&err).contains("must be an absolute path"), "{err}");
}

#[test]
fn missing_secrets_and_resources_are_all_reported() {
    let dir = Dir::new();
    dir.file(
        "base.toml",
        "[services.conversation]\npostgres = \"nope\"\ntoken = \"env:FLARE_TEST_OTHER\"\n",
    );
    let tree = ConfigTree::from_sources(&PRODUCT, &args(&dir), Vec::new()).unwrap();
    let err = tree.service::<Conversation>().unwrap_err();
    let text = messages(&err);
    assert_eq!(err.problems.len(), 2, "{text}");
    assert!(text.contains("env FLARE_TEST_OTHER is not set"), "{text}");
    assert!(text.contains("unknown postgres resource `nope`"), "{text}");
    assert!(!text.contains("tok"), "no secret values in errors: {text}");
}

#[test]
fn default_secret_reference_resolves_and_reports() {
    let dir = Dir::new();
    dir.file("base.toml", &format!("{BASE}{SERVICE}"));
    let c: Conversation = load(&dir, args(&dir), &[]).unwrap().service().unwrap();
    assert_eq!(c.token.expose(), "tok");
    assert_eq!(c.token.reference(), "env:FLARE_TEST_TOKEN");

    let only_pg = vec![("FLARE_TEST_PG_URL".to_string(), "postgres://x".to_string())];
    let err = ConfigTree::from_sources(&PRODUCT, &args(&dir), only_pg)
        .unwrap()
        .service::<Conversation>()
        .unwrap_err();
    assert!(
        messages(&err).contains("secret env:FLARE_TEST_TOKEN: env FLARE_TEST_TOKEN is not set"),
        "{err}"
    );
}

#[test]
fn resources_resolve_by_reference_and_unused_secrets_are_not_required() {
    let dir = Dir::new();
    dir.file(
        "base.toml",
        &format!("{BASE}max_connections = 32\n[resources.postgres.unused]\nurl = \"env:FLARE_TEST_UNUSED\"\n{SERVICE}"),
    );
    let tree = load(&dir, args(&dir), &[]).unwrap();
    let c: Conversation = tree.service().unwrap();
    let pg = tree.resource(&c.postgres).unwrap();
    assert_eq!(pg.url.expose(), "postgres://u:p@db/x");
    assert_eq!(pg.max_connections, 32);

    // 资源的类型错误在加载时就报，不等到有人引用
    let dir = Dir::new();
    dir.file("base.toml", &format!("{BASE}max_conections = 1\n"));
    let err = load(&dir, args(&dir), &[]).err().unwrap();
    assert!(
        messages(&err).contains("resources.postgres.conversation"),
        "{err}"
    );
}

#[test]
fn environment_name_comes_only_from_arguments() {
    let dir = Dir::new();
    dir.file("base.toml", "[deployment]\nenvironment = \"production\"\n");
    let err = load(&dir, args(&dir), &[]).err().unwrap();
    assert!(
        messages(&err).contains("deployment.environment: set by --env or FLARE_TEST_ENV"),
        "{err}"
    );

    let dir = Dir::new();
    dir.file("base.toml", BASE);
    let err = load(
        &dir,
        ConfigArgs {
            env: Some("prodution".into()),
            ..args(&dir)
        },
        &[],
    )
    .err()
    .unwrap();
    assert!(
        messages(&err).contains("environment `prodution` has no file"),
        "{err}"
    );

    dir.file(
        "environments/production.toml",
        "[deployment]\nregion = \"cn\"\n",
    );
    let tree = load(&dir, args(&dir), &[("FLARE_TEST_ENV", "production")]).unwrap();
    assert_eq!(tree.runtime().deployment.region.as_deref(), Some("cn"));
}

#[test]
fn locations_come_from_arguments_or_the_config_variable() {
    let tree = ConfigTree::from_sources(&PRODUCT, &ConfigArgs::default(), Vec::new()).unwrap();
    assert!(tree.files().is_empty());
    assert!(tree.summary().contains("none, defaults and env only"));
    assert_eq!(tree.runtime().registry.mode, RegistryMode::Static);
    assert_eq!(
        tree.default_listen::<Conversation>(),
        "0.0.0.0:50090".parse().unwrap()
    );

    let missing = ConfigArgs {
        config: vec!["/nonexistent/flare".into()],
        ..Default::default()
    };
    let err = ConfigTree::from_sources(&PRODUCT, &missing, Vec::new())
        .err()
        .unwrap();
    assert!(messages(&err).contains("does not exist"), "{err}");

    let dir = Dir::new();
    let a = dir.file("a.toml", "[observability.logging]\nlevel = \"a\"\n");
    let b = dir.file("b.toml", "[observability.logging]\nlevel = \"b\"\n");
    let joined = format!("{}:{}", a.display(), b.display());
    let tree = ConfigTree::from_sources(
        &PRODUCT,
        &ConfigArgs::default(),
        vec![("FLARE_TEST_CONFIG".into(), joined)],
    )
    .unwrap();
    assert_eq!(tree.runtime().observability.logging.level, "b");
    assert_eq!(tree.files(), &[a, b]);
}

#[test]
fn registry_rules() {
    let dir = Dir::new();
    dir.file("base.toml", "[deployment]\ntier = \"production\"\n[registry]\nmode = \"static\"\n[registry.static.core]\nconversaton = \"http://x:1\"\n");
    let text = messages(&load(&dir, args(&dir), &[]).err().unwrap());
    assert!(
        text.contains("registry.static.core.conversaton: not in the core service catalog"),
        "{text}"
    );
    assert!(
        text.contains("registry.mode: static registry is not allowed in the production tier"),
        "{text}"
    );

    let dir = Dir::new();
    dir.file(
        "base.toml",
        "[registry]\nmode = \"consul\"\n[registry.static.im]\ngroup = \"http://127.0.0.1:50203\"\n",
    );
    let text = messages(&load(&dir, args(&dir), &[]).err().unwrap());
    assert!(
        text.contains("registry.endpoints: required when mode is consul"),
        "{text}"
    );

    dir.file("base.toml", "[registry]\nmode = \"consul\"\nendpoints = [\"http://consul:8500\"]\n[registry.static.im]\ngroup = \"http://127.0.0.1:50203\"\n");
    let tree = load(&dir, args(&dir), &[]).unwrap();
    assert_eq!(
        tree.runtime()
            .registry
            .static_address("im", "group")
            .unwrap()
            .as_str(),
        "http://127.0.0.1:50203/"
    );
}

#[test]
fn validate_runs_with_tier_and_paths_are_prefixed() {
    let dir = Dir::new();
    dir.file("base.toml", &format!("{BASE}{SERVICE}batch_size = 5000\n[deployment]\ntier = \"production\"\n[registry]\nmode = \"consul\"\nendpoints = [\"http://c\"]\n"));
    let err = load(&dir, args(&dir), &[])
        .unwrap()
        .service::<Conversation>()
        .unwrap_err();
    let text = messages(&err);
    assert!(
        text.contains("services.conversation.batch_size: at most 1000"),
        "{text}"
    );
    assert!(
        text.contains("services.conversation.tags: required in production"),
        "{text}"
    );
}

#[test]
fn sections_outside_the_catalog_are_refused() {
    let tree = ConfigTree::from_sources(&PRODUCT, &ConfigArgs::default(), Vec::new()).unwrap();
    assert!(
        messages(&tree.service::<Stray>().unwrap_err())
            .contains("services.stray: not in the core service catalog")
    );
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CoreProduct {
    #[serde(default)]
    #[allow(dead_code)]
    mq_backend: Option<String>,
}
impl Validate for CoreProduct {}

#[test]
fn collect_merges_problems_from_several_sections() {
    let dir = Dir::new();
    dir.file("base.toml", "[product]\nmq_backend = 1\n[services.conversation]\npostgres = \"nope\"\nbatch_size = \"many\"\n");
    let tree = ConfigTree::from_sources(&PRODUCT, &args(&dir), Vec::new()).unwrap();
    let err = collect(|p| {
        let service = p.take(tree.service::<Conversation>());
        let product = p.take(tree.product::<CoreProduct>());
        Some((service?, product?))
    })
    .unwrap_err();
    let text = messages(&err);
    assert!(text.contains("services.conversation.batch_size"), "{text}");
    assert!(text.contains("product.mq_backend"), "{text}");
    assert_eq!(
        err.problems.len(),
        2,
        "serde stops at the first error in a section: {text}"
    );
}

#[test]
fn conventional_variables_are_lowest() {
    let tree = ConfigTree::from_sources(
        &PRODUCT,
        &ConfigArgs::default(),
        vec![("HOSTNAME".into(), "pod-1".into())],
    )
    .unwrap();
    assert_eq!(
        tree.runtime().deployment.instance_id.as_deref(),
        Some("pod-1")
    );

    let dir = Dir::new();
    dir.file("base.toml", "[deployment]\ninstance_id = \"fixed\"\n");
    let tree = ConfigTree::from_sources(
        &PRODUCT,
        &args(&dir),
        vec![("HOSTNAME".into(), "pod-1".into())],
    )
    .unwrap();
    assert_eq!(
        tree.runtime().deployment.instance_id.as_deref(),
        Some("fixed")
    );
}

#[test]
fn render_shows_origins_and_only_references() {
    let dir = Dir::new();
    dir.file("base.toml", &format!("{BASE}{SERVICE}"));
    let tree = load(
        &dir,
        ConfigArgs {
            print: true,
            ..args(&dir)
        },
        &[("FLARE_TEST__SERVICES__CONVERSATION__BATCH_SIZE", "7")],
    )
    .unwrap();
    let out = tree.render();
    assert!(
        out.contains("resources.postgres.conversation.url = \"env:FLARE_TEST_PG_URL\""),
        "{out}"
    );
    assert!(out.contains("services.conversation.batch_size = 7  # env FLARE_TEST__SERVICES__CONVERSATION__BATCH_SIZE"), "{out}");
    assert!(
        out.contains("deployment.environment = \"development\"  # --env"),
        "{out}"
    );
    assert!(!out.contains("postgres://"), "{out}");
    assert_eq!(handle_config_flags(&tree), Flow::Exit);
    assert_eq!(
        handle_config_flags(&load(&dir, args(&dir), &[]).unwrap()),
        Flow::Continue
    );
}

#[test]
fn numeric_looking_values_from_variables() {
    // 覆盖变量里的 "0123" 按 TOML 字面量解析成数字：字符串字段需要显式加引号
    let dir = Dir::new();
    dir.file("base.toml", &format!("{BASE}{SERVICE}"));
    let quoted: Conversation = load(
        &dir,
        args(&dir),
        &[("FLARE_TEST__SERVICES__CONVERSATION__LABEL", "\"0123\"")],
    )
    .unwrap()
    .service()
    .unwrap();
    assert_eq!(quoted.label.as_deref(), Some("0123"));
}

#[test]
fn arguments_are_extracted_and_the_rest_kept() {
    let input = [
        "flare-console",
        "--role=all",
        "--config",
        "/etc/a",
        "--config=/etc/b",
        "--env",
        "prod",
        "--set",
        "a.b=1",
        "--check-config",
        "initialize",
        "--",
        "--config",
        "x",
    ];
    let (args, rest) = ConfigArgs::extract(input.iter().map(|s| s.to_string())).unwrap();
    assert_eq!(
        args.config,
        vec![PathBuf::from("/etc/a"), PathBuf::from("/etc/b")]
    );
    assert_eq!(args.env.as_deref(), Some("prod"));
    assert_eq!(args.set, vec![("a.b".to_string(), "1".to_string())]);
    assert!(args.check && !args.print);
    assert_eq!(
        rest,
        [
            "flare-console",
            "--role=all",
            "initialize",
            "--",
            "--config",
            "x"
        ]
    );

    let err = ConfigArgs::extract(
        ["x", "--set", "novalue", "--env"]
            .iter()
            .map(|s| s.to_string()),
    )
    .unwrap_err();
    assert_eq!(err.problems.len(), 2, "{err}");
}

#[test]
fn a_fixed_resource_name_resolves_only_when_declared() {
    let dir = Dir::new();
    dir.file("base.toml", BASE);
    let tree = load(&dir, args(&dir), &[]).unwrap();
    let pg = tree
        .resource(&ResourceRef::<Postgres>::named("conversation"))
        .unwrap();
    assert_eq!(pg.url.expose(), "postgres://u:p@db/x");
    let err = tree
        .resource(&ResourceRef::<Postgres>::named("migrator"))
        .err()
        .unwrap();
    assert!(
        messages(&err).contains("resources.postgres.migrator: resource is not declared"),
        "{err}"
    );
}

/// 嵌套部分自己的 `Validate`，问题挂在段路径下。
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Limits {
    #[serde(default)]
    burst: u32,
}

impl Validate for Limits {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.burst == 0 {
            out.push("burst", "must not be 0");
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PushWorker {
    #[serde(default)]
    limits: Limits,
}

impl ServiceSection for PushWorker {
    const KEY: &'static str = "push_worker";
}

impl Validate for PushWorker {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        out.nested("limits", &self.limits, cx);
    }
}

#[test]
fn nested_parts_report_under_their_path() {
    let dir = Dir::new();
    dir.file("base.toml", "[services.push_worker.limits]\nburst = 0\n");
    let tree = load(&dir, args(&dir), &[]).unwrap();
    let err = tree.service::<PushWorker>().err().unwrap();
    assert!(
        messages(&err).contains("services.push_worker.limits.burst: must not be 0"),
        "{err}"
    );
    dir.file("base.toml", "[services.push_worker.limits]\nburst = 4\n");
    let tree = load(&dir, args(&dir), &[]).unwrap();
    assert_eq!(tree.service::<PushWorker>().unwrap().limits.burst, 4);
}
