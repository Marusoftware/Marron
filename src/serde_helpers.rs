//! Serde helpers shared by API modules.

use serde::{Deserialize, Deserializer};

/// Preserve the JSON merge-patch distinction between an omitted nullable
/// field (`None`) and an explicitly cleared field (`Some(None)`).
pub fn deserialize_nullable_field<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}
