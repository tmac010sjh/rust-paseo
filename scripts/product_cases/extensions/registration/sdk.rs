//! Resolve the standalone SDK's public root, not every pub item in private modules.
use quote::ToTokens;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use syn::{Expr, ImplItem, Item, Stmt, UseTree, Visibility};

fn exported(tree: &UseTree, names: &mut BTreeSet<String>) {
    match tree {
        UseTree::Group(group) => {
            for item in &group.items {
                exported(item, names);
            }
        }
        UseTree::Name(name) => assert!(names.insert(name.ident.to_string())),
        _ => panic!("unreviewed SDK export"),
    }
}

fn public(vis: &Visibility) -> bool {
    matches!(vis, Visibility::Public(_))
}

fn defaults(body: &syn::Block, rows: &mut Vec<Value>) {
    let Some(Stmt::Expr(Expr::Struct(init), None)) = body.stmts.last() else {
        panic!("unreviewed SDK config constructor");
    };
    assert!(init.path.is_ident("Self") && init.rest.is_none());
    for field in &init.fields {
        let name = field.member.to_token_stream().to_string();
        // The endpoint is an argument, not a default.
        if name == "address" && field.colon_token.is_none() {
            continue;
        }
        rows.push(json!([
            "default",
            format!("Config.{name}"),
            field.expr.to_token_stream().to_string()
        ]));
    }
}

pub fn inventory() -> Vec<Value> {
    let root = include_str!("../../../../sdk/rust/src/lib.rs");
    let mut modules = BTreeMap::from([
        ("client", include_str!("../../../../sdk/rust/src/client.rs")),
        (
            "directory",
            include_str!("../../../../sdk/rust/src/directory.rs"),
        ),
        (
            "transport",
            include_str!("../../../../sdk/rust/src/transport.rs"),
        ),
        ("wire", include_str!("../../../../sdk/rust/src/wire.rs")),
    ]);
    let mut exports = BTreeMap::<String, BTreeSet<String>>::new();
    let mut rows = Vec::new();
    let mut items = syn::parse_file(root).unwrap().items;
    for item in &items {
        match item {
            Item::Use(u) if public(&u.vis) => match &u.tree {
                UseTree::Path(path) => {
                    let module = path.ident.to_string();
                    assert!(modules.contains_key(module.as_str()));
                    exported(&path.tree, exports.entry(module).or_default());
                }
                UseTree::Rename(r) if r.ident == "paseo_protocol" => {
                    rows.push(json!(["export", r.rename.to_string(), r.ident.to_string()]));
                }
                _ => panic!("unreviewed SDK re-export"),
            },
            Item::Mod(m) if m.ident == "response_tests" && !public(&m.vis) => {}
            Item::Mod(m) => assert!(
                !public(&m.vis)
                    && m.content.is_none()
                    && modules.contains_key(m.ident.to_string().as_str())
            ),
            Item::Use(_) | Item::Enum(_) | Item::Type(_) | Item::Struct(_) | Item::Impl(_) => {}
            _ => panic!("unreviewed SDK root item"),
        }
    }
    let mut visible = BTreeSet::new();
    let mut methods = Vec::new();
    for module in ["", "client", "directory", "transport", "wire"] {
        if !module.is_empty() {
            items = syn::parse_file(modules.remove(module).unwrap())
                .unwrap()
                .items;
        }
        let mut names = exports.remove(module).unwrap_or_default();
        for item in items.drain(..) {
            let (id, vis) = match &item {
                Item::Enum(e) => (&e.ident, &e.vis),
                Item::Struct(s) => (&s.ident, &s.vis),
                Item::Type(t) => (&t.ident, &t.vis),
                Item::Impl(i) if i.trait_.is_none() => {
                    methods.push(i.clone());
                    continue;
                }
                _ => continue,
            };
            let ty = id.to_string();
            if !public(vis) || !(module.is_empty() || names.remove(&ty)) {
                continue;
            }
            assert!(visible.insert(ty.clone()));
            rows.push(json!(["type", ty, module]));
            match item {
                Item::Enum(e) => {
                    for v in e.variants {
                        rows.push(json!([
                            "variant",
                            format!("{ty}.{}", v.ident),
                            v.to_token_stream().to_string()
                        ]));
                    }
                }
                Item::Struct(s) => {
                    for f in s.fields.iter().filter(|f| public(&f.vis)) {
                        rows.push(json!([
                            "field",
                            format!("{ty}.{}", f.ident.as_ref().unwrap()),
                            f.ty.to_token_stream().to_string()
                        ]));
                    }
                }
                Item::Type(t) => rows.push(json!(["alias", ty, t.to_token_stream().to_string()])),
                _ => unreachable!(),
            }
        }
        assert!(names.is_empty(), "unresolved SDK export");
    }
    for block in methods {
        let ty = block.self_ty.to_token_stream().to_string();
        if !visible.contains(&ty) {
            continue;
        }
        for item in block.items {
            let ImplItem::Fn(f) = item else {
                panic!("unreviewed associated SDK item");
            };
            if public(&f.vis) {
                let name = format!("{ty}.{}", f.sig.ident);
                if name == "Config.new" {
                    defaults(&f.block, &mut rows);
                }
                rows.push(json!(["method", name, f.sig.to_token_stream().to_string()]));
            }
        }
    }
    rows
}
