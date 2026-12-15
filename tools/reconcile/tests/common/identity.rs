pub const ACTIVE: &str = r#"walshadow_tenant_info{tenant="fixture",dbname="postgres",phase="active",destination="snowflake"} 1"#;

pub fn active_scrape(system: &str) -> String {
    format!(
        "{ACTIVE}\nwalshadow_source_info{{system_id=\"{system}\"}} 1\nwalshadow_source_timeline 1\n# EOF\n"
    )
}
