# Run on a real PTY. The leaf publishes the complete chain only after setsid
# and after all three processes have installed their signal dispositions.
set -eu
trap '' HUP TERM
case "$1" in
    leaf)
        printf '%s %s %s' "$2" "$3" "$$" > chain
        : > ready
        exec sleep 60
        ;;
    child)
        setsid /bin/sh tree.sh leaf "$2" "$$" &
        wait
        ;;
    *)
        stty raw -echo
        if [ "$1" = term ]; then trap - TERM; fi
        /bin/sh tree.sh child "$$" &
        IFS= read -r line
        if [ "$1" = blocked ]; then
            [ "$line" = start ]
            : > consumed
            exec sleep 60
        fi
        [ "$line" = finish ]
        printf 'tail' >&2
        exit 37
        ;;
esac
