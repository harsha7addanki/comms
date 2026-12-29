use proc_macro::{TokenStream};

/// Derive `Debug`, `Clone`, `PartialEq`, `serde::Serialize`, and
/// `serde::Deserialize` on a message enum or struct.
///
/// This is intended for message types exchanged over comms IPC channels. The
/// `serde` crate is referenced via `serde(crate = "serde")` so the derive works
/// regardless of how the consumer imports `serde`.
///
/// # Example
///
/// ```ignore
/// use comms_macros::ipc_message;
///
/// #[ipc_message]
/// enum Request {
///     Add(i32, i32),
///     Quit,
/// }
/// ```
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
