"""
Worker System
Handles job execution with retry logic and graceful shutdown.
"""

import os
import signal
import subprocess
import threading
import time
import uuid
from typing import Optional, Dict, Any, List
from datetime import datetime

from models import Job, JobResult, JobState
from queue import JobQueue


class Worker:
    """
    Individual worker that processes jobs from the queue.
    
    Each worker runs in its own thread and can execute shell commands,
    handle retries, and manage graceful shutdown.
    """
    
    def __init__(self, 
                 job_queue: JobQueue,
                 worker_id: Optional[str] = None,
                 max_execution_time: int = 300):  # 5 minutes default
        """
        Initialize worker.
        
        Args:
            job_queue: JobQueue instance
            worker_id: Unique worker identifier
            max_execution_time: Maximum job execution time in seconds
        """
        self.worker_id = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        self.job_queue = job_queue
        self.max_execution_time = max_execution_time
        
        self._running = False
        self._thread = None
        self._current_job = None
        self._shutdown_event = threading.Event()
        
        # Statistics
        self.jobs_processed = 0
        self.jobs_succeeded = 0
        self.jobs_failed = 0
        self.started_at = None
    
    def start(self):
        """Start the worker thread"""
        if not self._running:
            self._running = True
            self.started_at = datetime.utcnow()
            self._thread = threading.Thread(target=self._work_loop, daemon=False)
            self._thread.start()
            
            # Register with job queue
            self.job_queue.register_worker(self.worker_id, {
                'started_at': self.started_at.isoformat(),
                'jobs_processed': self.jobs_processed,
                'current_job': None
            })
            
            print(f"Worker {self.worker_id} started")
    
    def stop(self, timeout: int = 30):
        """
        Stop the worker gracefully.
        
        Args:
            timeout: Maximum time to wait for current job to finish
        """
        if self._running:
            print(f"Worker {self.worker_id} stopping gracefully...")
            self._running = False
            self._shutdown_event.set()
            
            # Wait for current job to finish
            if self._thread:
                self._thread.join(timeout=timeout)
                
                if self._thread.is_alive():
                    print(f"Worker {self.worker_id} did not stop within timeout")
                else:
                    print(f"Worker {self.worker_id} stopped")
            
            # Unregister from job queue
            self.job_queue.unregister_worker(self.worker_id)
    
    def _work_loop(self):
        """Main worker loop"""
        while self._running and not self._shutdown_event.is_set():
            try:
                job = self.job_queue.get_next_job()
                
                if job:
                    self._current_job = job
                    self._process_job(job)
                    self._current_job = None
                else:
                    # No jobs available, wait a bit
                    self._shutdown_event.wait(timeout=1.0)
                    
            except Exception as e:
                print(f"Worker {self.worker_id} error: {e}")
                time.sleep(1.0)
    
    def _process_job(self, job: Job):
        """
        Process a single job.
        
        Args:
            job: Job instance to process
        """
        print(f"Worker {self.worker_id} processing job {job.id}: {job.command}")
        
        start_time = time.time()
        result = self._execute_command(job.command)
        execution_time = time.time() - start_time
        
        self.jobs_processed += 1
        
        if result.success:
            self.jobs_succeeded += 1
            self.job_queue.complete_job(job.id, result.output)
            print(f"Worker {self.worker_id} completed job {job.id} in {execution_time:.2f}s")
        else:
            self.jobs_failed += 1
            error_msg = f"Exit code {result.exit_code}: {result.error}"
            self.job_queue.fail_job(job.id, error_msg)
            print(f"Worker {self.worker_id} failed job {job.id}: {error_msg}")
    
    def _execute_command(self, command: str) -> JobResult:
        """
        Execute a shell command.
        
        Args:
            command: Shell command to execute
            
        Returns:
            JobResult with execution details
        """
        start_time = time.time()
        
        try:
            # Execute command with timeout
            process = subprocess.Popen(
                command,
                shell=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                universal_newlines=True
            )
            
            stdout, stderr = process.communicate(timeout=self.max_execution_time)
            execution_time = time.time() - start_time
            
            success = process.returncode == 0
            
            return JobResult(
                success=success,
                exit_code=process.returncode,
                output=stdout.strip(),
                error=stderr.strip(),
                execution_time=execution_time
            )
            
        except subprocess.TimeoutExpired:
            process.kill()
            execution_time = time.time() - start_time
            
            return JobResult(
                success=False,
                exit_code=-1,
                output="",
                error=f"Command timed out after {self.max_execution_time} seconds",
                execution_time=execution_time
            )
            
        except Exception as e:
            execution_time = time.time() - start_time
            
            return JobResult(
                success=False,
                exit_code=-1,
                output="",
                error=f"Execution error: {str(e)}",
                execution_time=execution_time
            )
    
    def get_status(self) -> Dict[str, Any]:
        """Get worker status information"""
        uptime = None
        if self.started_at:
            uptime = (datetime.utcnow() - self.started_at).total_seconds()
        
        return {
            'worker_id': self.worker_id,
            'running': self._running,
            'started_at': self.started_at.isoformat() if self.started_at else None,
            'uptime_seconds': uptime,
            'jobs_processed': self.jobs_processed,
            'jobs_succeeded': self.jobs_succeeded,
            'jobs_failed': self.jobs_failed,
            'current_job': self._current_job.id if self._current_job else None
        }


class WorkerManager:
    """
    Manages multiple workers and handles orchestration.
    """
    
    def __init__(self, job_queue: JobQueue):
        """
        Initialize worker manager.
        
        Args:
            job_queue: JobQueue instance
        """
        self.job_queue = job_queue
        self.workers: Dict[str, Worker] = {}
        self._shutdown_requested = False
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def start_workers(self, count: int = 1, max_execution_time: int = 300) -> List[str]:
        """
        Start multiple workers.
        
        Args:
            count: Number of workers to start
            max_execution_time: Maximum job execution time per worker
            
        Returns:
            List of worker IDs that were started
        """
        started_workers = []
        
        for i in range(count):
            worker_id = f"worker-{len(self.workers) + 1}"
            worker = Worker(
                job_queue=self.job_queue,
                worker_id=worker_id,
                max_execution_time=max_execution_time
            )
            
            worker.start()
            self.workers[worker_id] = worker
            started_workers.append(worker_id)
        
        print(f"Started {count} workers: {', '.join(started_workers)}")
        return started_workers
    
    def stop_workers(self, worker_ids: Optional[List[str]] = None, timeout: int = 30):
        """
        Stop workers gracefully.
        
        Args:
            worker_ids: Specific worker IDs to stop (None for all)
            timeout: Maximum time to wait for workers to stop
        """
        if worker_ids is None:
            worker_ids = list(self.workers.keys())
        
        # Stop workers
        for worker_id in worker_ids:
            if worker_id in self.workers:
                self.workers[worker_id].stop(timeout)
                del self.workers[worker_id]
        
        print(f"Stopped {len(worker_ids)} workers")
    
    def stop_all_workers(self, timeout: int = 30):
        """Stop all workers"""
        self.stop_workers(timeout=timeout)
    
    def get_worker_status(self) -> Dict[str, Any]:
        """Get status of all workers"""
        return {
            worker_id: worker.get_status()
            for worker_id, worker in self.workers.items()
        }
    
    def get_worker_count(self) -> int:
        """Get number of active workers"""
        return len(self.workers)
    
    def is_any_worker_running(self) -> bool:
        """Check if any workers are running"""
        return any(worker._running for worker in self.workers.values())
    
    def wait_for_workers(self):
        """Wait for all workers to finish (blocking)"""
        try:
            while self.is_any_worker_running() and not self._shutdown_requested:
                time.sleep(1.0)
        except KeyboardInterrupt:
            print("\nGraceful shutdown requested...")
            self._shutdown_requested = True
            self.stop_all_workers()
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals"""
        print(f"\nReceived signal {signum}, initiating graceful shutdown...")
        self._shutdown_requested = True
        self.stop_all_workers()


class JobExecutor:
    """
    Standalone job executor for single job execution.
    """
    
    @staticmethod
    def execute_job(job: Job, max_execution_time: int = 300) -> JobResult:
        """
        Execute a single job synchronously.
        
        Args:
            job: Job to execute
            max_execution_time: Maximum execution time in seconds
            
        Returns:
            JobResult with execution details
        """
        start_time = time.time()
        
        try:
            process = subprocess.Popen(
                job.command,
                shell=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                universal_newlines=True
            )
            
            stdout, stderr = process.communicate(timeout=max_execution_time)
            execution_time = time.time() - start_time
            
            success = process.returncode == 0
            
            return JobResult(
                success=success,
                exit_code=process.returncode,
                output=stdout.strip(),
                error=stderr.strip(),
                execution_time=execution_time
            )
            
        except subprocess.TimeoutExpired:
            process.kill()
            execution_time = time.time() - start_time
            
            return JobResult(
                success=False,
                exit_code=-1,
                output="",
                error=f"Command timed out after {max_execution_time} seconds",
                execution_time=execution_time
            )
            
        except Exception as e:
            execution_time = time.time() - start_time
            
            return JobResult(
                success=False,
                exit_code=-1,
                output="",
                error=f"Execution error: {str(e)}",
                execution_time=execution_time
            )