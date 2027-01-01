//! Inspect the actual Clap registration without executing discovered commands.
#[allow(dead_code)]
#[path = "../../../../crates/paseo-cli/src/args.rs"]
mod args;
mod sdk;

use clap::{Command, CommandFactory};
use quote::ToTokens;
use serde_json::{Value, json};
use syn::{ImplItem, Item, Visibility};

fn visit(cmd: &Command, path: &[&str], result: &mut Vec<Value>) {
    let arguments: Vec<_> = cmd.get_arguments().map(|a| {
        let values: Vec<_> = a.get_possible_values().iter().map(|v| json!({
            "names":v.get_name_and_aliases().collect::<Vec<_>>(), "hidden":v.is_hide_set()
        })).collect();
        json!({
            "id":a.get_id().as_str(), "long":a.get_long(), "short":a.get_short(),
            "aliases":a.get_all_aliases().unwrap_or_default(),
            "short_aliases":a.get_all_short_aliases().unwrap_or_default(),
            "visible":a.get_visible_aliases().unwrap_or_default(),
            "visible_short":a.get_visible_short_aliases().unwrap_or_default(),
            "global":a.is_global_set(), "hidden":a.is_hide_set(), "required":a.is_required_set(),
            "action":format!("{:?}",a.get_action()), "arity":format!("{:?}",a.get_num_args()),
            "defaults":a.get_default_values().iter().map(|s|s.to_str().unwrap()).collect::<Vec<_>>(),
            "values":values
        })
    }).collect();
    result.push(json!({
        "path":path, "hidden":cmd.is_hide_set(), "arguments":arguments,
        "aliases":cmd.get_all_aliases().collect::<Vec<_>>(),
        "visible":cmd.get_visible_aliases().collect::<Vec<_>>(),
        "long":cmd.get_long_flag(), "short":cmd.get_short_flag(),
        "help_command":cmd.find_subcommand("help").is_some(),
        "short_aliases":cmd.get_all_short_flag_aliases().collect::<Vec<_>>(),
        "long_aliases":cmd.get_all_long_flag_aliases().collect::<Vec<_>>()
    }));
    for child in cmd.get_subcommands() {
        // Do not traverse Clap's synthetic duplicate help tree.
        if child.get_name() == "help" {
            continue;
        }
        let mut next = path.to_vec();
        next.push(child.get_name());
        visit(child, &next, result);
    }
}

fn client() -> Vec<Value> {
    let mut api = Vec::new();
    let code = include_str!("../../../../crates/paseo-cli/src/client.rs");
    for item in syn::parse_file(code).unwrap().items {
        match item {
            Item::Fn(f) if matches!(f.vis, Visibility::Public(_)) => {
                api.push(json!([
                    f.sig.ident.to_string(),
                    f.sig.to_token_stream().to_string()
                ]));
            }
            Item::Impl(i) if i.trait_.is_none() => {
                let ty = i.self_ty.to_token_stream().to_string();
                for method in i.items {
                    if let ImplItem::Fn(f) = method
                        && matches!(f.vis, Visibility::Public(_))
                    {
                        api.push(json!([
                            format!("{ty}.{}", f.sig.ident),
                            f.sig.to_token_stream().to_string()
                        ]));
                    }
                }
            }
            Item::Struct(s) if matches!(s.vis, Visibility::Public(_)) => {
                for f in s.fields {
                    if matches!(f.vis, Visibility::Public(_)) {
                        api.push(json!([
                            format!("{}.{}", s.ident, f.ident.unwrap()),
                            f.ty.to_token_stream().to_string()
                        ]));
                    }
                }
            }
            Item::Const(c) if matches!(c.vis, Visibility::Public(_)) => {
                api.push(json!([
                    c.ident.to_string(),
                    c.to_token_stream().to_string()
                ]));
            }
            _ => {}
        }
    }
    api
}

fn main() {
    let mut cli = args::Cli::command();
    // Only the isolated audit helper can replay the two superseded Clap
    // declarations. Exercise Clap itself and never invoke an action.
    if std::env::args().nth(1).as_deref() == Some("--prior-project-help") {
        let argv: Vec<_> = std::env::args().skip(2).collect();
        assert!(matches!(argv.as_slice(), [home, dir, project, .., help]
            if home == "--home" && dir == "./home" && project == "project" && help == "--help"));
        cli.mut_subcommand("project", |project| {
            project
                .mut_subcommand("rename", |command| command.hide(true))
                .mut_subcommand("create", |command| {
                    command.mut_arg("path", |arg| arg.required(true))
                })
        })
        .try_get_matches_from(std::iter::once("rust-paseo".to_owned()).chain(argv))
        .unwrap_err()
        .exit()
    }
    cli.build();
    let mut commands = Vec::new();
    visit(&cli, &[], &mut commands);
    println!(
        "{}",
        json!({"commands":commands, "client":client(), "sdk":sdk::inventory()})
    );
}
