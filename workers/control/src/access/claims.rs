use serde::{Deserialize, Deserializer};

#[derive(Deserialize)]
pub(super) struct Claims {
    pub(super) iss: String,
    #[serde(deserialize_with = "deserialize_audience")]
    pub(super) aud: Vec<String>,
    pub(super) exp: u64,
    #[serde(default, deserialize_with = "not_before")]
    pub(super) nbf: Option<u64>,
}

fn deserialize_audience<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Audience {
        Single(String),
        Multiple(Vec<String>),
    }

    let audiences = match Audience::deserialize(deserializer)? {
        Audience::Single(audience) => vec![audience],
        Audience::Multiple(audiences) => audiences,
    };
    if audiences.is_empty() || audiences.iter().any(String::is_empty) {
        return Err(serde::de::Error::custom(
            "aud must contain non-empty strings",
        ));
    }
    Ok(audiences)
}

fn not_before<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<u64>, D::Error> {
    // Access service tokens omit nbf. When present it must be a NumericDate.
    u64::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests {
    use super::Claims;
    use serde_json::json;

    #[test]
    fn service_token_claims_accept_string_audience_without_nbf() {
        let claims: Claims = serde_json::from_str(
            r#"{"iss":"https://team.cloudflareaccess.com","aud":"app","exp":2000000000}"#,
        )
        .unwrap();

        assert_eq!(claims.iss, "https://team.cloudflareaccess.com");
        assert_eq!(claims.aud, ["app"]);
        assert_eq!(claims.exp, 2_000_000_000);
        assert_eq!(claims.nbf, None);
    }

    #[test]
    fn user_token_claims_accept_array_audience() {
        let claims: Claims = serde_json::from_str(
            r#"{"iss":"https://team.cloudflareaccess.com","aud":["other","app"],"exp":2000000000,"nbf":1000000000}"#,
        )
        .unwrap();

        assert_eq!(claims.aud, ["other", "app"]);
        assert_eq!(claims.nbf, Some(1_000_000_000));
    }

    #[test]
    fn claims_reject_empty_or_non_string_audiences() {
        for aud in [
            json!(""),
            json!([]),
            json!(["app", ""]),
            json!(42),
            json!(null),
            json!(["app", 42]),
        ] {
            let claims = json!({
                "iss": "https://team.cloudflareaccess.com",
                "exp": 2_000_000_000,
                "aud": aud,
            });
            assert!(
                serde_json::from_value::<Claims>(claims).is_err(),
                "aud: {aud}"
            );
        }
    }
}
