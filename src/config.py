"""
Configuration Management
Handles system configuration and settings persistence.
"""

import json
import os
from typing import Any, Dict, Optional
from pathlib import Path


class Config:
    """
    Configuration manager for QueueCTL system.
    
    Handles loading, saving, and managing configuration settings
    with reasonable defaults for all parameters.
    """
    
    DEFAULT_CONFIG = {
        'max_retries': 3,
        'backoff_base': 2.0,
        'max_execution_time': 300,  # 5 minutes
        'worker_count': 1,
        'db_path': 'queuectl.db',
        'cleanup_days': 30,
        'retry_check_interval': 30,  # seconds
        'stale_job_timeout': 30,  # minutes
    }
    
    def __init__(self, config_path: str = "queuectl.config.json"):
        """
        Initialize configuration manager.
        
        Args:
            config_path: Path to configuration file
        """
        self.config_path = config_path
        self.config = self.DEFAULT_CONFIG.copy()
        self.load()
    
    def load(self):
        """Load configuration from file"""
        if os.path.exists(self.config_path):
            try:
                with open(self.config_path, 'r') as f:
                    file_config = json.load(f)
                    self.config.update(file_config)
            except Exception as e:
                print(f"Warning: Failed to load config from {self.config_path}: {e}")
                print("Using default configuration")
    
    def save(self):
        """Save current configuration to file"""
        try:
            with open(self.config_path, 'w') as f:
                json.dump(self.config, f, indent=2)
        except Exception as e:
            print(f"Error saving config to {self.config_path}: {e}")
            return False
        return True
    
    def get(self, key: str, default: Any = None) -> Any:
        """
        Get configuration value.
        
        Args:
            key: Configuration key
            default: Default value if key not found
            
        Returns:
            Configuration value
        """
        return self.config.get(key, default)
    
    def set(self, key: str, value: Any) -> bool:
        """
        Set configuration value.
        
        Args:
            key: Configuration key
            value: Configuration value
            
        Returns:
            True if value was set and saved successfully
        """
        # Validate configuration values
        if not self._validate_config_value(key, value):
            return False
        
        self.config[key] = value
        return self.save()
    
    def get_all(self) -> Dict[str, Any]:
        """Get all configuration values"""
        return self.config.copy()
    
    def reset_to_defaults(self) -> bool:
        """Reset configuration to defaults"""
        self.config = self.DEFAULT_CONFIG.copy()
        return self.save()
    
    def _validate_config_value(self, key: str, value: Any) -> bool:
        """
        Validate configuration value.
        
        Args:
            key: Configuration key
            value: Value to validate
            
        Returns:
            True if value is valid
        """
        validators = {
            'max_retries': lambda x: isinstance(x, int) and x >= 0,
            'backoff_base': lambda x: isinstance(x, (int, float)) and x > 0,
            'max_execution_time': lambda x: isinstance(x, int) and x > 0,
            'worker_count': lambda x: isinstance(x, int) and x > 0,
            'db_path': lambda x: isinstance(x, str) and len(x.strip()) > 0,
            'cleanup_days': lambda x: isinstance(x, int) and x > 0,
            'retry_check_interval': lambda x: isinstance(x, int) and x > 0,
            'stale_job_timeout': lambda x: isinstance(x, int) and x > 0,
        }
        
        if key in validators:
            if not validators[key](value):
                print(f"Invalid value for {key}: {value}")
                return False
        
        return True
    
    def print_config(self):
        """Print current configuration in a readable format"""
        print("Current QueueCTL Configuration:")
        print("=" * 35)
        
        for key, value in sorted(self.config.items()):
            default_marker = " (default)" if key in self.DEFAULT_CONFIG and self.DEFAULT_CONFIG[key] == value else ""
            print(f"{key:20} = {value}{default_marker}")
        
        print(f"\nConfiguration file: {self.config_path}")
    
    def export_config(self, export_path: str) -> bool:
        """
        Export configuration to a different file.
        
        Args:
            export_path: Path to export configuration
            
        Returns:
            True if export was successful
        """
        try:
            with open(export_path, 'w') as f:
                json.dump(self.config, f, indent=2)
            print(f"Configuration exported to {export_path}")
            return True
        except Exception as e:
            print(f"Error exporting config to {export_path}: {e}")
            return False
    
    def import_config(self, import_path: str) -> bool:
        """
        Import configuration from a file.
        
        Args:
            import_path: Path to import configuration from
            
        Returns:
            True if import was successful
        """
        if not os.path.exists(import_path):
            print(f"Configuration file not found: {import_path}")
            return False
        
        try:
            with open(import_path, 'r') as f:
                imported_config = json.load(f)
            
            # Validate all imported values
            for key, value in imported_config.items():
                if not self._validate_config_value(key, value):
                    print(f"Skipping invalid configuration: {key} = {value}")
                    continue
                self.config[key] = value
            
            return self.save()
            
        except Exception as e:
            print(f"Error importing config from {import_path}: {e}")
            return False


# Global configuration instance
_config_instance = None


def get_config(config_path: Optional[str] = None) -> Config:
    """
    Get global configuration instance.
    
    Args:
        config_path: Optional path to configuration file
        
    Returns:
        Config instance
    """
    global _config_instance
    
    if _config_instance is None:
        _config_instance = Config(config_path or "queuectl.config.json")
    
    return _config_instance


def init_config(config_path: str = "queuectl.config.json") -> Config:
    """
    Initialize configuration with specific path.
    
    Args:
        config_path: Path to configuration file
        
    Returns:
        Config instance
    """
    global _config_instance
    _config_instance = Config(config_path)
    return _config_instance