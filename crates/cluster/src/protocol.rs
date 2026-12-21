//! This module contains only generated bindings, not application code.
#![allow(
    clippy::inline_modules,
    reason = "Prost emits nested modules; Clippy reports them only for OUT_DIR inside the workspace"
)]
#![expect(
    unreachable_pub,
    unused_qualifications,
    unused_results,
    clippy::absolute_paths,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::as_conversions,
    clippy::default_trait_access,
    clippy::derive_partial_eq_without_eq,
    clippy::doc_markdown,
    clippy::doc_paragraphs_missing_punctuation,
    clippy::empty_structs_with_brackets,
    clippy::excessive_nesting,
    clippy::min_ident_chars,
    clippy::missing_const_for_fn,
    clippy::shadow_reuse,
    clippy::too_many_arguments,
    clippy::too_many_lines,
    clippy::type_complexity,
    reason = "prost and tonic generate these declarations and their own lint attributes in OUT_DIR"
)]

tonic::include_proto!("paint.lan");
