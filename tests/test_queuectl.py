#!/usr/bin/env python3
"""
Test Script for QueueCTL
Validates all core functionality including edge cases and concurrency.
"""

import os
import sys
import time
import json
import subprocess
import threading
from pathlib import Path

# Add src directory to path
sys.path.insert(0, str(Path(__file__).parent.parent / 'src'))

from models import Job, JobState
from queue import JobQueue
from worker import Worker, WorkerManager
from config import Config


class QueueCTLTester:
    """Comprehensive test suite for QueueCTL"""
    
    def __init__(self):
        self.test_db = "test_queuectl.db"
        self.test_config = "test_queuectl.config.json"
        self.passed = 0
        self.failed = 0
        self.results = []
    
    def setup(self):
        """Setup test environment"""
        # Clean up any existing test files
        for file in [self.test_db, self.test_config]:
            if os.path.exists(file):
                os.remove(file)
        
        print("Setting up test environment...")
    
    def cleanup(self):
        """Clean up test environment"""
        for file in [self.test_db, self.test_config]:
            if os.path.exists(file):
                os.remove(file)
        
        print("Test environment cleaned up")
    
    def assert_test(self, condition, test_name, error_msg=""):
        """Assert a test condition"""
        if condition:
            self.passed += 1
            self.results.append(f"✓ {test_name}")
            print(f"✓ {test_name}")
        else:
            self.failed += 1
            self.results.append(f"✗ {test_name}: {error_msg}")
            print(f"✗ {test_name}: {error_msg}")
    
    def test_job_creation(self):
        """Test job creation and serialization"""
        print("\n--- Testing Job Creation ---")
        
        job = Job("echo 'test'", max_retries=5)
        
        self.assert_test(
            job.command == "echo 'test'",
            "Job command set correctly"
        )
        
        self.assert_test(
            job.max_retries == 5,
            "Job max_retries set correctly"
        )
        
        self.assert_test(
            job.state == JobState.PENDING,
            "Job initial state is pending"
        )
        
        # Test JSON serialization
        job_dict = job.to_dict()
        job_from_dict = Job.from_dict(job_dict)
        
        self.assert_test(
            job_from_dict.id == job.id,
            "Job serialization preserves ID"
        )
        
        self.assert_test(
            job_from_dict.command == job.command,
            "Job serialization preserves command"
        )
    
    def test_queue_operations(self):
        """Test basic queue operations"""
        print("\n--- Testing Queue Operations ---")
        
        queue = JobQueue(self.test_db)
        
        # Test enqueue
        job = queue.enqueue("echo 'hello'", max_retries=2)
        
        self.assert_test(
            job.command == "echo 'hello'",
            "Job enqueued with correct command"
        )
        
        # Test get job
        retrieved_job = queue.get_job(job.id)
        
        self.assert_test(
            retrieved_job is not None,
            "Job retrieved from queue"
        )
        
        self.assert_test(
            retrieved_job.id == job.id,
            "Retrieved job has correct ID"
        )
        
        # Test get next job
        next_job = queue.get_next_job()
        
        self.assert_test(
            next_job is not None,
            "Next job retrieved from queue"
        )
        
        self.assert_test(
            next_job.state == JobState.PROCESSING,
            "Job marked as processing when retrieved"
        )
        
        # Test complete job
        success = queue.complete_job(next_job.id, "test output")
        
        self.assert_test(
            success,
            "Job marked as completed"
        )
        
        completed_job = queue.get_job(next_job.id)
        
        self.assert_test(
            completed_job.state == JobState.COMPLETED,
            "Job state updated to completed"
        )
    
    def test_retry_logic(self):
        """Test retry and DLQ logic"""
        print("\n--- Testing Retry Logic ---")
        
        queue = JobQueue(self.test_db)
        
        # Create a job with 2 retries
        job = queue.enqueue("false", max_retries=2)  # 'false' command always fails
        
        # Simulate first failure
        queue.get_next_job()  # Mark as processing
        queue.fail_job(job.id, "First failure")
        
        failed_job = queue.get_job(job.id)
        
        self.assert_test(
            failed_job.state == JobState.FAILED,
            "Job marked as failed after first attempt"
        )
        
        self.assert_test(
            failed_job.attempts == 1,
            "Job attempt count incremented"
        )
        
        # Simulate second failure
        queue.reset_job_to_pending(job.id)
        queue.get_next_job()
        queue.fail_job(job.id, "Second failure")
        
        dead_job = queue.get_job(job.id)
        
        self.assert_test(
            dead_job.state == JobState.DEAD,
            "Job moved to DLQ after max retries"
        )
        
        # Test DLQ retry
        retry_success = queue.retry_dlq_job(job.id)
        
        self.assert_test(
            retry_success,
            "Job successfully retried from DLQ"
        )
        
        retried_job = queue.get_job(job.id)
        
        self.assert_test(
            retried_job.state == JobState.PENDING,
            "Retried job back to pending state"
        )
        
        self.assert_test(
            retried_job.attempts == 0,
            "Retried job attempts reset to 0"
        )
    
    def test_worker_execution(self):
        """Test worker job execution"""
        print("\n--- Testing Worker Execution ---")
        
        queue = JobQueue(self.test_db)
        
        # Test successful job
        success_job = queue.enqueue("echo 'success test'")
        
        worker = Worker(queue, max_execution_time=30)
        worker.start()
        
        # Wait for job to be processed
        time.sleep(2)
        
        processed_job = queue.get_job(success_job.id)
        
        self.assert_test(
            processed_job.state == JobState.COMPLETED,
            "Worker successfully completed job"
        )
        
        self.assert_test(
            "success test" in (processed_job.output or ""),
            "Job output captured correctly"
        )
        
        # Test failing job
        fail_job = queue.enqueue("exit 1")
        
        # Wait for job to be processed
        time.sleep(2)
        
        failed_job = queue.get_job(fail_job.id)
        
        self.assert_test(
            failed_job.state == JobState.FAILED,
            "Worker marked failing job as failed"
        )
        
        worker.stop()
        
        # Test invalid command
        invalid_job = queue.enqueue("nonexistent_command_12345")
        
        worker2 = Worker(queue, max_execution_time=10)
        worker2.start()
        
        time.sleep(2)
        
        invalid_processed = queue.get_job(invalid_job.id)
        
        self.assert_test(
            invalid_processed.state in [JobState.FAILED, JobState.DEAD],
            "Invalid command handled gracefully"
        )
        
        worker2.stop()
    
    def test_concurrency(self):
        """Test concurrent worker processing"""
        print("\n--- Testing Concurrency ---")
        
        queue = JobQueue(self.test_db)
        
        # Enqueue multiple jobs
        job_ids = []
        for i in range(5):
            job = queue.enqueue(f"echo 'job {i}'")
            job_ids.append(job.id)
        
        # Start multiple workers
        workers = []
        for i in range(3):
            worker = Worker(queue)
            worker.start()
            workers.append(worker)
        
        # Wait for all jobs to be processed
        time.sleep(3)
        
        # Check all jobs completed
        completed_count = 0
        for job_id in job_ids:
            job = queue.get_job(job_id)
            if job.state == JobState.COMPLETED:
                completed_count += 1
        
        self.assert_test(
            completed_count == 5,
            f"All 5 jobs completed by concurrent workers ({completed_count}/5)"
        )
        
        # Stop workers
        for worker in workers:
            worker.stop()
    
    def test_persistence(self):
        """Test data persistence across restarts"""
        print("\n--- Testing Persistence ---")
        
        # Create jobs in first queue instance
        queue1 = JobQueue(self.test_db)
        
        job1 = queue1.enqueue("echo 'persistent job 1'")
        job2 = queue1.enqueue("echo 'persistent job 2'")
        
        queue1.get_next_job()  # Mark job1 as processing
        queue1.complete_job(job1.id, "completed output")
        
        # Create new queue instance (simulating restart)
        queue2 = JobQueue(self.test_db)
        
        # Check jobs persisted
        persisted_job1 = queue2.get_job(job1.id)
        persisted_job2 = queue2.get_job(job2.id)
        
        self.assert_test(
            persisted_job1 is not None,
            "Completed job persisted across restart"
        )
        
        self.assert_test(
            persisted_job1.state == JobState.COMPLETED,
            "Job state persisted correctly"
        )
        
        self.assert_test(
            persisted_job2 is not None,
            "Pending job persisted across restart"
        )
        
        self.assert_test(
            persisted_job2.state == JobState.PENDING,
            "Pending job state persisted correctly"
        )
    
    def test_configuration(self):
        """Test configuration management"""
        print("\n--- Testing Configuration ---")
        
        config = Config(self.test_config)
        
        # Test default values
        self.assert_test(
            config.get('max_retries') == 3,
            "Default max_retries is 3"
        )
        
        # Test setting values
        success = config.set('max_retries', 5)
        
        self.assert_test(
            success,
            "Configuration value set successfully"
        )
        
        self.assert_test(
            config.get('max_retries') == 5,
            "Configuration value updated correctly"
        )
        
        # Test persistence
        config2 = Config(self.test_config)
        
        self.assert_test(
            config2.get('max_retries') == 5,
            "Configuration persisted across instances"
        )
        
        # Test validation
        invalid_success = config.set('max_retries', -1)
        
        self.assert_test(
            not invalid_success,
            "Invalid configuration values rejected"
        )
    
    def test_cli_integration(self):
        """Test CLI commands via subprocess"""
        print("\n--- Testing CLI Integration ---")
        
        cli_script = Path(__file__).parent.parent / 'queuectl.py'
        
        # Test enqueue command
        result = subprocess.run([
            sys.executable, str(cli_script), 'enqueue', 'echo "CLI test"'
        ], capture_output=True, text=True)
        
        self.assert_test(
            result.returncode == 0,
            "CLI enqueue command executed successfully"
        )
        
        self.assert_test(
            "Job enqueued successfully" in result.stdout,
            "CLI enqueue command output correct"
        )
        
        # Test status command
        result = subprocess.run([
            sys.executable, str(cli_script), 'status'
        ], capture_output=True, text=True)
        
        self.assert_test(
            result.returncode == 0,
            "CLI status command executed successfully"
        )
        
        self.assert_test(
            "QueueCTL Status" in result.stdout,
            "CLI status command output correct"
        )
        
        # Test list command
        result = subprocess.run([
            sys.executable, str(cli_script), 'list', '--json'
        ], capture_output=True, text=True)
        
        self.assert_test(
            result.returncode == 0,
            "CLI list command executed successfully"
        )
        
        # Verify JSON output
        try:
            jobs_data = json.loads(result.stdout)
            self.assert_test(
                isinstance(jobs_data, list),
                "CLI list --json returns valid JSON array"
            )
        except json.JSONDecodeError:
            self.assert_test(
                False,
                "CLI list --json returns invalid JSON"
            )
    
    def run_all_tests(self):
        """Run all test scenarios"""
        print("QueueCTL Test Suite")
        print("=" * 50)
        
        self.setup()
        
        try:
            self.test_job_creation()
            self.test_queue_operations()
            self.test_retry_logic()
            self.test_worker_execution()
            self.test_concurrency()
            self.test_persistence()
            self.test_configuration()
            self.test_cli_integration()
            
        except Exception as e:
            print(f"\nUnexpected error during testing: {e}")
            self.failed += 1
        
        finally:
            self.cleanup()
        
        self.print_summary()
    
    def print_summary(self):
        """Print test results summary"""
        print("\n" + "=" * 50)
        print("TEST RESULTS SUMMARY")
        print("=" * 50)
        
        total = self.passed + self.failed
        success_rate = (self.passed / total * 100) if total > 0 else 0
        
        print(f"Total Tests: {total}")
        print(f"Passed: {self.passed}")
        print(f"Failed: {self.failed}")
        print(f"Success Rate: {success_rate:.1f}%")
        
        if self.failed > 0:
            print("\nFailed Tests:")
            for result in self.results:
                if result.startswith("✗"):
                    print(f"  {result}")
        
        print("\nAll Results:")
        for result in self.results:
            print(f"  {result}")


def main():
    """Main test runner"""
    tester = QueueCTLTester()
    tester.run_all_tests()
    
    # Exit with error code if any tests failed
    return 1 if tester.failed > 0 else 0


if __name__ == '__main__':
    sys.exit(main())