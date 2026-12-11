//! Values of `sceneItemEnumOrNumber`.

use alloc::string::String;

use serde::{Deserialize, Serialize};

/// Blend mode of a value.
///
/// OBS 30 answers `GetSceneItemList` with the enum name (`"OBS_BLEND_NORMAL"`),
/// while earlier builds sent the numeric `obs_blending_type`. Both decode here,
/// so a value can be read from either.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum EnumOrNumber {
    /// Numeric `obs_blending_type`.
    Number(i64),
    /// Enum name as sent by OBS 30 and later.
    Name(String),
}

impl EnumOrNumber {
    /// The numeric value when this came from a build that sends numbers.
    #[must_use]
    pub fn as_number(&self) -> Option<i64> {
        match self {
            Self::Number(value) => Some(*value),
            Self::Name(_) => None,
        }
    }

    /// The enum name when this came from OBS 30 or later.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Name(value) => Some(value.as_str()),
            Self::Number(_) => None,
        }
    }
}
#[cfg(test)]
mod tests {
    use super::EnumOrNumber;
    use alloc::string::ToString;
    use serde_json::json;

    #[test]
    fn decodes_the_enum_name_from_obs_30() {
        let value: EnumOrNumber = serde_json::from_value(json!("OBS_BLEND_NORMAL")).unwrap();
        assert_eq!(value, EnumOrNumber::Name("OBS_BLEND_NORMAL".to_string()));
    }

    #[test]
    fn decodes_the_number_from_older_builds() {
        let value: EnumOrNumber = serde_json::from_value(json!(0)).unwrap();
        assert_eq!(value, EnumOrNumber::Number(0));
    }

    #[test]
    fn roundtrips_each_encoding() {
        for raw in [json!("OBS_BLEND_ADDITIVE"), json!(4)] {
            let value: EnumOrNumber = serde_json::from_value(raw.clone()).unwrap();
            assert_eq!(serde_json::to_value(&value).unwrap(), raw);
        }
    }
}
