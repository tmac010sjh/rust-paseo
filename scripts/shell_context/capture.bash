# Sourced in an interactive --noprofile --norc Bash on a private PTY.
source "$COMPLETIONS/rust-paseo.bash" || exit 1
[[ $(complete -p rust-paseo) == 'complete -F _rust_paseo rust-paseo' ]] || exit 1

# Observe the registered function in Readline's completion context. Do not set
# COMP_WORDS/CWORD, split on '=' ourselves, or change the returned COMPREPLY.
_observe() {
    _rust_paseo "$@" || exit 1
    observed=("$COMP_LINE" "$COMP_POINT" "${COMPREPLY[@]}")
}
complete -F _observe rust-paseo
_report() {
    printf '\036'
    printf '%s\0' "$READLINE_LINE" "$READLINE_POINT" "${observed[@]}"
    printf '\037'
    observed=()
    READLINE_LINE=
    READLINE_POINT=0
}
set -o emacs
bind -x '"\C-]":_report' || exit 1
printf '\036ready\0\037'
