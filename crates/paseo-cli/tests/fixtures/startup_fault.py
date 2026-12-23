# Included in the offline provider peer after spawn; all paths are test-owned.
fault = Path(os.environ['STARTUP_FAULT_FILE']).read_text()
if fault:
    sys.stderr.write('bare-secret prompt-secret token=credential-secret /secret-path\n')
    sys.stderr.write('x' * 32768 + '\nPermission denied\n')
    sys.stderr.flush()
    # Ignore TERM across exec so even an immediate leader exit leaves the
    # inherited stdout open until the runtime reaps the process group.
    previous = signal.signal(signal.SIGTERM, signal.SIG_IGN)
    try:
        descendant()
    finally:
        signal.signal(signal.SIGTERM, previous)
    if fault == 'handshake_exit':
        sys.exit(23)
    if fault == 'clean_exit':
        sys.exit(0)
    if fault == 'signal':
        os.kill(os.getpid(), signal.SIGUSR1)
    if fault == 'protocol':
        print('not-json prompt-secret', flush=True)
    if fault == 'handshake_timeout':
        while True:
            time.sleep(1)


def reject_request(kind, message):
    if kind in ('prompt', 'user', 'turn/start'):
        if fault == 'turn_exit':
            sys.exit(23)
        if fault == 'turn_clean_exit':
            sys.exit(0)
        if fault == 'turn_killed':
            os.kill(os.getpid(), signal.SIGKILL)
        if fault not in ('turn_reject', 'turn_reject_exit', 'turn_rate', 'turn_network'):
            return False
    elif (kind not in ('get_state', 'initialize', 'control_request')
          or fault not in ('handshake_reject', 'handshake_rate', 'handshake_network')):
        return False
    private = 'prompt-secret token=credential-secret'
    rate = fault.endswith('_rate')
    # Codex carries the status only in the numeric RPC error code.
    if rate and provider != 'codex':
        private = 'HTTP 429 ' + private
    if fault.endswith('_network'):
        private = 'ECONNREFUSED ' + private
    if provider == 'pi':
        emit({'type': 'response', 'id': message['id'], 'success': False, 'error': private})
    elif provider == 'codex':
        emit({'id': message['id'], 'error': {'code': 429 if rate else -32000, 'message': private}})
    elif kind == 'user':
        emit({'type': 'result', 'subtype': 'error_during_execution', 'is_error': True,
              'uuid': 'rejected', 'session_id': native, 'errors': [private]})
    else:
        emit({'type': 'control_response', 'response': {'subtype': 'error',
              'request_id': message['request_id'], 'error': private}})
    if fault == 'turn_reject_exit':
        sys.exit(23)
    return True
