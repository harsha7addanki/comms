use proc_macro::{TokenStream};

#[proc_macro_attribute]
pub fn ipc_message(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let prefix: TokenStream = "#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)] #[serde(crate = \"serde\")]"
        .parse()
        .expect("valid attribute tokens");

    let mut out = TokenStream::new();
    out.extend(prefix);
    out.extend(item);
    out
}
