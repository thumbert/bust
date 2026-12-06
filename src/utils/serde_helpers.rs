use std::fmt::{self};

use jiff::ZonedDateTime;
use serde::{
    de::{self, Visitor},
    Deserializer, Serializer,
};

pub fn serialize_zoned_as_offset<S>(z: &ZonedDateTime, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    serializer.serialize_str(&z.strftime("%Y-%m-%d %H:%M:%S%:z").to_string())
}

// Custom deserialization function for the ZonedDateTime field
pub fn deserialize_zoned_assume_la<'de, D>(deserializer: D) -> Result<ZonedDateTime, D::Error>
where
    D: Deserializer<'de>,
{
    struct ZonedVisitor;

    impl Visitor<'_> for ZonedVisitor {
        type Value = ZonedDateTime;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a timestamp string with or without a zone name")
        }

        fn visit_str<E>(self, v: &str) -> Result<ZonedDateTime, E>
        where
            E: de::Error,
        {
            // Otherwise, append the assumed zone
            let s = format!("{v}[America/Los_Angeles]");
            ZonedDateTime::strptime("%F %T%:z[%Q]", &s).map_err(E::custom)
        }
    }
    deserializer.deserialize_str(ZonedVisitor)
}

// Custom deserialization function for the ZonedDateTime field
pub fn deserialize_zoned_assume_ny<'de, D>(deserializer: D) -> Result<ZonedDateTime, D::Error>
where
    D: Deserializer<'de>,
{
    struct ZonedVisitor;

    impl Visitor<'_> for ZonedVisitor {
        type Value = ZonedDateTime;

        fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
            formatter.write_str("a timestamp string with or without a zone name")
        }

        fn visit_str<E>(self, v: &str) -> Result<ZonedDateTime, E>
        where
            E: de::Error,
        {
            // Otherwise, append the assumed zone
            let s = format!("{v}[America/New_York]");
            ZonedDateTime::strptime("%F %T%:z[%Q]", &s).map_err(E::custom)
        }
    }
    deserializer.deserialize_str(ZonedVisitor)
}
