#!/usr/bin/env python3
"""
Demo Script for QueueCTL
Demonstrates key functionality and provides usage examples.
"""

import os
import sys
import time
import subprocess
from pathlib import Path


def run_command(cmd, description=""):
    """Run a command and display output"""
    if description:
        print(f"\n--- {description} ---")
    
    print(f"$ {cmd}")
    
    try:
        result = subprocess.run(
            cmd, 
            shell=True, 
            capture_output=True, 
            text=True,
            timeout=30
        )
        
        if result.stdout:
            print(result.stdout)
        if result.stderr:
            print("STDERR:", result.stderr)
        
        return result.returncode == 0
        
    except subprocess.TimeoutExpired:
        print("Command timed out")
        return False
    except Exception as e:
        print(f"Error: {e}")
        return False


def demo_basic_usage():
    """Demonstrate basic QueueCTL usage"""
    print("QueueCTL Demo - Basic Usage")
    print("=" * 50)
    
    cli_script = Path(__file__).parent.parent / 'queuectl.py'
    python_cmd = sys.executable
    
    # Show initial status
    run_command(f'{python_cmd} {cli_script} status', "Initial Status")
    
    # Enqueue some jobs
    run_command(f'{python_cmd} {cli_script} enqueue "echo \'Hello from Job 1\'"', "Enqueue Job 1")
    run_command(f'{python_cmd} {cli_script} enqueue "echo \'Hello from Job 2\'"', "Enqueue Job 2")
    run_command(f'{python_cmd} {cli_script} enqueue "sleep 2 && echo \'Slow job completed\'"', "Enqueue Slow Job")
    
    # Show jobs in queue
    run_command(f'{python_cmd} {cli_script} list', "List All Jobs")
    
    # Show pending jobs specifically
    run_command(f'{python_cmd} {cli_script} list --state pending', "List Pending Jobs")
    
    # Start a worker (non-daemon for demo)
    print("\n--- Starting Worker (will process jobs) ---")
    print("Starting worker to process jobs...")
    
    # Start worker in background
    worker_process = subprocess.Popen([
        python_cmd, str(cli_script), 'worker', 'start', '--count', '1'
    ])
    
    # Give worker time to process jobs
    time.sleep(5)
    
    # Stop worker
    subprocess.run([python_cmd, str(cli_script), 'worker', 'stop'])
    worker_process.terminate()
    
    # Show final status
    run_command(f'{python_cmd} {cli_script} status', "Final Status")
    run_command(f'{python_cmd} {cli_script} list', "Final Job List")


def demo_retry_and_dlq():
    """Demonstrate retry logic and Dead Letter Queue"""
    print("\n\nQueueCTL Demo - Retry Logic and DLQ")
    print("=" * 50)
    
    cli_script = Path(__file__).parent.parent / 'queuectl.py'
    python_cmd = sys.executable
    
    # Enqueue a failing job
    run_command(f'{python_cmd} {cli_script} enqueue "exit 1"', "Enqueue Failing Job")
    
    # Configure for faster demo (reduce retries)
    run_command(f'{python_cmd} {cli_script} config set max_retries 2', "Set Max Retries to 2")
    
    # Start worker to process the failing job
    print("\n--- Processing Failing Job ---")
    print("Starting worker to process failing job (will retry and move to DLQ)...")
    
    worker_process = subprocess.Popen([
        python_cmd, str(cli_script), 'worker', 'start', '--count', '1'
    ])
    
    # Give time for retries
    time.sleep(8)
    
    # Stop worker
    subprocess.run([python_cmd, str(cli_script), 'worker', 'stop'])
    worker_process.terminate()
    
    # Show DLQ
    run_command(f'{python_cmd} {cli_script} dlq list', "Check Dead Letter Queue")
    
    # Show how to retry from DLQ
    print("\n--- Retrying from DLQ ---")
    print("Note: In a real scenario, you might fix the job or change the command before retrying")


def demo_configuration():
    """Demonstrate configuration management"""
    print("\n\nQueueCTL Demo - Configuration Management")
    print("=" * 50)
    
    cli_script = Path(__file__).parent.parent / 'queuectl.py'
    python_cmd = sys.executable
    
    # Show current configuration
    run_command(f'{python_cmd} {cli_script} config show', "Show Current Configuration")
    
    # Modify some settings
    run_command(f'{python_cmd} {cli_script} config set max_retries 5', "Set Max Retries to 5")
    run_command(f'{python_cmd} {cli_script} config set backoff_base 3.0', "Set Backoff Base to 3.0")
    
    # Show updated configuration
    run_command(f'{python_cmd} {cli_script} config show', "Show Updated Configuration")
    
    # Reset to defaults
    run_command(f'{python_cmd} {cli_script} config reset', "Reset to Defaults")
    run_command(f'{python_cmd} {cli_script} config show', "Show Default Configuration")


def demo_json_job_format():
    """Demonstrate JSON job format"""
    print("\n\nQueueCTL Demo - JSON Job Format")
    print("=" * 50)
    
    cli_script = Path(__file__).parent.parent / 'queuectl.py'
    python_cmd = sys.executable
    
    # Enqueue job with JSON format
    json_job = '{"id":"custom-job-1","command":"echo \'Custom Job\'","max_retries":1}'
    run_command(f'{python_cmd} {cli_script} enqueue \'{json_job}\'', "Enqueue Job with JSON")
    
    # Show jobs in JSON format
    run_command(f'{python_cmd} {cli_script} list --json', "List Jobs in JSON Format")


def cleanup_demo():
    """Clean up demo artifacts"""
    print("\n\nCleaning up demo artifacts...")
    
    # Clean up database and config files
    for file in ["queuectl.db", "queuectl.config.json"]:
        if os.path.exists(file):
            os.remove(file)
            print(f"Removed {file}")


def main():
    """Main demo runner"""
    print("QueueCTL - Background Job Queue System Demo")
    print("=" * 60)
    print("This demo will showcase the key features of QueueCTL")
    print("including job enqueueing, worker processing, retries, and DLQ.")
    print("\nPress Ctrl+C at any time to stop the demo.")
    
    try:
        demo_basic_usage()
        demo_retry_and_dlq()
        demo_configuration()
        demo_json_job_format()
        
        print("\n\nDemo completed successfully!")
        print("You can now explore QueueCTL further using the CLI commands.")
        print("\nFor help with any command, use: python queuectl.py <command> --help")
        
    except KeyboardInterrupt:
        print("\n\nDemo interrupted by user")
    except Exception as e:
        print(f"\nDemo error: {e}")
    finally:
        cleanup_demo()


if __name__ == '__main__':
    main()