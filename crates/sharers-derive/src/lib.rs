//! Procedural macros for Sharers.

use proc_macro::TokenStream;

/// Placeholder schema derive.
#[proc_macro_derive(SharersSchema, attributes(sharers))]
pub fn derive_sharers_schema(_input: TokenStream) -> TokenStream {
    TokenStream::new()
}
