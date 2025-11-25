import logging
import os
from utils.logger import setup_logger

def test_setup_logger(tmp_path):
    log_file = tmp_path / "test.log"
    logger = setup_logger("test_logger", log_file)
    
    assert logger.name == "test_logger"
    assert logger.level == logging.INFO
    # Handlers might be duplicated if setup_logger is called multiple times in same process without cleanup, 
    # but for a fresh test it should be fine.
    # setup_logger checks for handlers, so it shouldn't duplicate.
    assert len(logger.handlers) > 0
    
    logger.info("Test message")
    
    assert log_file.exists()
    with open(log_file, 'r') as f:
        content = f.read()
        assert "Test message" in content
