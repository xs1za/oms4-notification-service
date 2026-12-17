def pytest_configure(config) -> None:
    config.addinivalue_line("markers", "e2e: infrastructure end-to-end checks")
    config.addinivalue_line("markers", "e2e_docker: opt-in OMS4 Docker E2E check")
    config.addinivalue_line("markers", "e2e_kind: opt-in OMS4 Kind E2E check")
