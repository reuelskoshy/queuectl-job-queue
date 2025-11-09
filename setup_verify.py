#!/usr/bin/env python3
"""
Quick setup and verification script for QueueCTL
"""

import os
import sys
import subprocess
from pathlib import Path


def run_command(cmd, description="", timeout=30):
    """Run a command and return success status"""
    print(f"→ {description}")
    print(f"  $ {cmd}")
    
    try:
        result = subprocess.run(
            cmd,
            shell=True,
            capture_output=True,
            text=True,
            timeout=timeout,
            cwd=Path(__file__).parent
        )
        
        if result.returncode == 0:
            print("  ✓ Success")
            if result.stdout.strip():
                # Show first few lines of output
                lines = result.stdout.strip().split('\n')[:3]
                for line in lines:
                    print(f"    {line}")
                if len(result.stdout.strip().split('\n')) > 3:
                    print("    ...")
        else:
            print("  ✗ Failed")
            if result.stderr:
                print(f"    Error: {result.stderr.strip()}")
        
        return result.returncode == 0
        
    except subprocess.TimeoutExpired:
        print("  ✗ Timeout")
        return False
    except Exception as e:
        print(f"  ✗ Error: {e}")
        return False


def main():
    """Main setup and verification"""
    print("QueueCTL Setup and Verification")
    print("=" * 40)
    
    python_cmd = sys.executable
    cli_script = "queuectl.py"
    
    success_count = 0
    total_tests = 8
    
    # Test 1: Basic CLI help
    if run_command(f"{python_cmd} {cli_script} --help", "Testing CLI help"):
        success_count += 1
    
    # Test 2: Show initial status
    if run_command(f"{python_cmd} {cli_script} status", "Testing status command"):
        success_count += 1
    
    # Test 3: Configuration management
    if run_command(f"{python_cmd} {cli_script} config show", "Testing configuration"):
        success_count += 1
    
    # Test 4: Enqueue a job
    if run_command(f"{python_cmd} {cli_script} enqueue \"echo 'Setup test job'\"", "Testing job enqueue"):
        success_count += 1
    
    # Test 5: List jobs
    if run_command(f"{python_cmd} {cli_script} list", "Testing job listing"):
        success_count += 1
    
    # Test 6: JSON output
    if run_command(f"{python_cmd} {cli_script} list --json", "Testing JSON output"):
        success_count += 1
    
    # Test 7: DLQ operations
    if run_command(f"{python_cmd} {cli_script} dlq list", "Testing DLQ operations"):
        success_count += 1
    
    # Test 8: Worker start/stop (quick test)
    if run_command(f"{python_cmd} {cli_script} worker start --count 1", "Testing worker start", timeout=5):
        run_command(f"{python_cmd} {cli_script} worker stop", "Stopping worker", timeout=5)
        success_count += 1
    
    print("\n" + "=" * 40)
    print("SETUP VERIFICATION RESULTS")
    print("=" * 40)
    print(f"Passed: {success_count}/{total_tests}")
    
    if success_count == total_tests:
        print("✓ QueueCTL is ready to use!")
        print("\nNext steps:")
        print("1. Start workers: python queuectl.py worker start --daemon")
        print("2. Enqueue jobs: python queuectl.py enqueue 'your-command'")
        print("3. Monitor: python queuectl.py status")
    else:
        print("✗ Some tests failed. Please check the output above.")
        return 1
    
    # Cleanup test artifacts
    print("\n→ Cleaning up test artifacts")
    for file in ["queuectl.db", "queuectl.config.json"]:
        if os.path.exists(file):
            os.remove(file)
            print(f"  Removed {file}")
    
    return 0


if __name__ == '__main__':
    sys.exit(main())