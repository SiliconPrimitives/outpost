use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Traits {
    #[serde(default)]
    pub attributes: BTreeMap<String, String>,
    #[serde(default)]
    pub tags: BTreeSet<String>,
}

impl Traits {
    pub fn matches(
        &self,
        match_attrs: &BTreeMap<String, String>,
        required_tags: &[String],
    ) -> bool {
        for (k, expected) in match_attrs {
            match self.attributes.get(k) {
                Some(actual) if actual == expected => {}
                _ => return false,
            }
        }
        for tag in required_tags {
            if !self.tags.contains(tag) {
                return false;
            }
        }
        true
    }

    pub fn merge_overrides(&mut self, overrides: &Traits) {
        for (k, v) in &overrides.attributes {
            self.attributes.insert(k.clone(), v.clone());
        }
        for tag in &overrides.tags {
            self.tags.insert(tag.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_traits_matching() {
        let mut t = Traits::default();
        t.attributes.insert("os".into(), "linux".into());
        t.attributes.insert("arch".into(), "aarch64".into());
        t.tags.insert("sbc".into());
        t.tags.insert("canbus".into());

        let mut q = BTreeMap::new();
        q.insert("os".into(), "linux".into());
        assert!(t.matches(&q, &["sbc".into()]));
        assert!(!t.matches(&q, &["gpu".into()]));

        q.insert("arch".into(), "x86_64".into());
        assert!(!t.matches(&q, &[]));
    }
}
