# Private ZLE session. Load the checked-in #compdef through normal autoload.
bindkey -e
fpath=("$COMPLETIONS" $fpath)
autoload -Uz compinit
compinit -D -u || exit 1
[[ $_comps[rust-paseo] == _rust-paseo ]] || exit 1
unsetopt AUTO_LIST AUTO_MENU MENU_COMPLETE
bindkey '^I' complete-word
_report() {
    printf '\036%s\0%s\0\037' "$BUFFER" "$CURSOR"
    BUFFER=''
    CURSOR=0
    zle reset-prompt
}
zle -N _report
bindkey '^]' _report || exit 1
printf '\036ready\0\037'
