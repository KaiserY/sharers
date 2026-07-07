//! Lightweight localization catalog helpers for Sharers.

use std::borrow::Cow;

use sharers_core::TextKey;

const EN_US_SCHEMA: &str = include_str!("../i18n/en-US/schema.ftl");
const EN_US_ENDPOINT: &str = include_str!("../i18n/en-US/endpoint.ftl");
const ZH_CN_SCHEMA: &str = include_str!("../i18n/zh-CN/schema.ftl");
const ZH_CN_ENDPOINT: &str = include_str!("../i18n/zh-CN/endpoint.ftl");

/// Supported built-in locales.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Locale {
    /// English, United States.
    EnUs,
    /// Simplified Chinese, China.
    ZhCn,
}

impl Locale {
    /// Return the BCP 47 locale tag.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::EnUs => "en-US",
            Self::ZhCn => "zh-CN",
        }
    }
}

/// Localized text lookup.
pub trait Localizer {
    /// Resolve a text key for a locale, falling back to the key itself.
    fn text<'a>(&'a self, key: TextKey, locale: Locale) -> Cow<'a, str>;
}

/// Built-in include-str backed catalog.
#[derive(Debug, Default, Clone, Copy)]
pub struct EmbeddedCatalog;

impl EmbeddedCatalog {
    /// Create the built-in catalog.
    pub const fn new() -> Self {
        Self
    }

    /// Resolve a key from the built-in catalog.
    pub fn lookup(&self, key: TextKey, locale: Locale) -> Option<&'static str> {
        lookup_locale(locale, key.as_str()).or_else(|| lookup_locale(Locale::EnUs, key.as_str()))
    }
}

impl Localizer for EmbeddedCatalog {
    fn text<'a>(&'a self, key: TextKey, locale: Locale) -> Cow<'a, str> {
        match self.lookup(key, locale) {
            Some(value) => Cow::Borrowed(value),
            None => Cow::Borrowed(key.as_str()),
        }
    }
}

/// Return the built-in catalog.
pub const fn embedded() -> EmbeddedCatalog {
    EmbeddedCatalog::new()
}

fn lookup_locale(locale: Locale, key: &str) -> Option<&'static str> {
    match locale {
        Locale::EnUs => {
            lookup_resource(EN_US_SCHEMA, key).or_else(|| lookup_resource(EN_US_ENDPOINT, key))
        }
        Locale::ZhCn => {
            lookup_resource(ZH_CN_SCHEMA, key).or_else(|| lookup_resource(ZH_CN_ENDPOINT, key))
        }
    }
}

fn lookup_resource(resource: &'static str, key: &str) -> Option<&'static str> {
    for line in resource.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        let Some((raw_key, raw_value)) = line.split_once('=') else {
            continue;
        };

        if raw_key.trim() == key {
            return Some(raw_value.trim());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn resolves_builtin_locale_text() {
        let catalog = embedded();

        assert_eq!(
            catalog.text(TextKey::new("column-close-label"), Locale::EnUs),
            "Close"
        );
        assert_eq!(
            catalog.text(TextKey::new("column-close-label"), Locale::ZhCn),
            "收盘"
        );
    }

    #[test]
    fn falls_back_to_english_then_key() {
        let catalog = embedded();

        assert_eq!(
            catalog.text(TextKey::new("endpoint-stock-zh-a-hist-title"), Locale::ZhCn),
            "沪深京 A 股历史行情"
        );
        assert_eq!(
            catalog.text(TextKey::new("missing.key"), Locale::ZhCn),
            "missing.key"
        );
    }

    #[test]
    fn bundled_resources_use_simple_fluent_message_ids() -> TestResult {
        for resource in [EN_US_SCHEMA, EN_US_ENDPOINT, ZH_CN_SCHEMA, ZH_CN_ENDPOINT] {
            for line in resource.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }

                let Some((key, _)) = line.split_once('=') else {
                    return Err(std::io::Error::other("invalid Fluent line without '='").into());
                };
                assert!(is_simple_fluent_message_id(key.trim()));
            }
        }
        Ok(())
    }

    fn is_simple_fluent_message_id(key: &str) -> bool {
        let mut chars = key.chars();
        let Some(first) = chars.next() else {
            return false;
        };

        (first.is_ascii_alphabetic() || first == '_')
            && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    }
}
