use super::*;

impl std::fmt::Debug for InstanceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstanceConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("secure", &self.secure)
            .field("tls_server_name", &self.tls_server_name)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instance_debug_omits_password() {
        let mut config = EmitterConfig::default();
        config.conn.password = "primary-canary".into();
        config.instances.insert(
            "secondary".into(),
            InstanceConfig {
                host: "replica.example".into(),
                password: "secondary-canary".into(),
                ..Default::default()
            },
        );
        for text in [format!("{config:?}"), format!("{config:#?}")] {
            assert!(text.contains("replica.example"));
            assert!(!text.contains("canary"));
        }
    }
}
