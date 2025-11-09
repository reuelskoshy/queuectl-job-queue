"""
Job Queue Management
Handles job enqueueing, dequeuing, and state management with thread-safe operations.
"""

import threading
import time
from typing import List, Optional, Dict, Any
from datetime import datetime

from models import Job, JobState
from database import Database


class JobQueue:
    """
    Main job queue manager that handles all job operations.
    
    Provides thread-safe operations for managing jobs across
    multiple worker processes with proper state transitions.
    """
    
    def __init__(self, db_path: str = "queuectl.db"):
        """
        Initialize job queue.
        
        Args:
            db_path: Path to SQLite database file
        """
        self.db = Database(db_path)
        self.lock = threading.RLock()
        self._active_workers = {}
        self._worker_lock = threading.Lock()
    
    def enqueue(self, command: str, max_retries: int = 3, job_id: Optional[str] = None) -> Job:
        """
        Add a new job to the queue.
        
        Args:
            command: Shell command to execute
            max_retries: Maximum retry attempts
            job_id: Custom job ID (auto-generated if None)
            
        Returns:
            Created Job instance
            
        Raises:
            ValueError: If command is empty or invalid
        """
        if not command or not command.strip():
            raise ValueError("Command cannot be empty")
        
        with self.lock:
            job = Job(
                command=command.strip(),
                job_id=job_id,
                max_retries=max_retries
            )
            
            if self.db.save_job(job):
                return job
            else:
                raise RuntimeError(f"Failed to save job {job.id} to database")
    
    def get_next_job(self) -> Optional[Job]:
        """
        Get the next available job for processing.
        
        This method atomically retrieves and marks a job as processing
        to prevent race conditions between workers.
        
        Returns:
            Job instance or None if no jobs available
        """
        with self.lock:
            return self.db.get_next_pending_job()
    
    def complete_job(self, job_id: str, output: str = "") -> bool:
        """
        Mark a job as completed.
        
        Args:
            job_id: Job identifier
            output: Job execution output
            
        Returns:
            True if update was successful
        """
        with self.lock:
            return self.db.update_job_state(
                job_id, 
                JobState.COMPLETED, 
                output=output
            )
    
    def fail_job(self, job_id: str, error: str = "") -> bool:
        """
        Mark a job as failed and increment attempt counter.
        
        Args:
            job_id: Job identifier
            error: Error message
            
        Returns:
            True if update was successful
        """
        with self.lock:
            job = self.db.get_job(job_id)
            if not job:
                return False
            
            # Increment attempts and check if should move to DLQ
            new_attempts = job.attempts + 1
            
            if new_attempts >= job.max_retries:
                # Move to dead letter queue
                return self.db.update_job_state(
                    job_id,
                    JobState.DEAD,
                    error=error,
                    increment_attempts=True
                )
            else:
                # Mark as failed for retry
                return self.db.update_job_state(
                    job_id,
                    JobState.FAILED,
                    error=error,
                    increment_attempts=True
                )
    
    def reset_job_to_pending(self, job_id: str) -> bool:
        """
        Reset a job back to pending state (useful for retries).
        
        Args:
            job_id: Job identifier
            
        Returns:
            True if update was successful
        """
        with self.lock:
            return self.db.update_job_state(job_id, JobState.PENDING)
    
    def get_job(self, job_id: str) -> Optional[Job]:
        """
        Retrieve a specific job by ID.
        
        Args:
            job_id: Job identifier
            
        Returns:
            Job instance or None if not found
        """
        return self.db.get_job(job_id)
    
    def list_jobs(self, state: Optional[JobState] = None, limit: Optional[int] = None) -> List[Job]:
        """
        List jobs, optionally filtered by state.
        
        Args:
            state: Job state filter (None for all jobs)
            limit: Maximum number of jobs to return
            
        Returns:
            List of Job instances
        """
        if state:
            return self.db.get_jobs_by_state(state, limit)
        else:
            # Get all jobs by combining all states
            all_jobs = []
            for job_state in JobState:
                jobs = self.db.get_jobs_by_state(job_state, limit)
                all_jobs.extend(jobs)
            
            # Sort by creation time
            all_jobs.sort(key=lambda x: x.created_at)
            
            if limit:
                all_jobs = all_jobs[:limit]
            
            return all_jobs
    
    def get_dlq_jobs(self) -> List[Job]:
        """
        Get all jobs in the Dead Letter Queue.
        
        Returns:
            List of dead jobs
        """
        return self.db.get_jobs_by_state(JobState.DEAD)
    
    def retry_dlq_job(self, job_id: str) -> bool:
        """
        Retry a job from the Dead Letter Queue.
        
        Args:
            job_id: Job identifier
            
        Returns:
            True if job was successfully moved back to pending
        """
        with self.lock:
            job = self.db.get_job(job_id)
            if not job or job.state != JobState.DEAD:
                return False
            
            # Reset attempts and move back to pending
            job.attempts = 0
            job.update_state(JobState.PENDING)
            
            return self.db.save_job(job)
    
    def get_status(self) -> Dict[str, Any]:
        """
        Get comprehensive queue status.
        
        Returns:
            Dictionary with queue statistics and worker information
        """
        counts = self.db.get_job_counts()
        
        with self._worker_lock:
            active_workers = len(self._active_workers)
        
        return {
            'job_counts': counts,
            'active_workers': active_workers,
            'total_jobs': sum(counts.values()),
            'timestamp': datetime.utcnow().isoformat() + 'Z'
        }
    
    def process_retries(self, base_delay: float = 2.0) -> int:
        """
        Process failed jobs that are ready for retry.
        
        Args:
            base_delay: Base delay for exponential backoff
            
        Returns:
            Number of jobs moved back to pending
        """
        with self.lock:
            ready_jobs = self.db.get_failed_jobs_ready_for_retry(base_delay)
            retry_count = 0
            
            for job in ready_jobs:
                if self.reset_job_to_pending(job.id):
                    retry_count += 1
            
            return retry_count
    
    def register_worker(self, worker_id: str, worker_info: Dict[str, Any]):
        """
        Register an active worker.
        
        Args:
            worker_id: Unique worker identifier
            worker_info: Worker metadata
        """
        with self._worker_lock:
            self._active_workers[worker_id] = {
                **worker_info,
                'registered_at': datetime.utcnow().isoformat()
            }
    
    def unregister_worker(self, worker_id: str):
        """
        Unregister a worker.
        
        Args:
            worker_id: Worker identifier
        """
        with self._worker_lock:
            self._active_workers.pop(worker_id, None)
    
    def get_active_workers(self) -> Dict[str, Any]:
        """
        Get information about active workers.
        
        Returns:
            Dictionary of active worker information
        """
        with self._worker_lock:
            return self._active_workers.copy()
    
    def cleanup_stale_processing_jobs(self, timeout_minutes: int = 30) -> int:
        """
        Reset processing jobs that have been stuck for too long.
        
        Args:
            timeout_minutes: Timeout in minutes for processing jobs
            
        Returns:
            Number of jobs reset
        """
        with self.lock:
            processing_jobs = self.db.get_jobs_by_state(JobState.PROCESSING)
            reset_count = 0
            current_time = datetime.utcnow()
            
            for job in processing_jobs:
                time_diff = (current_time - job.updated_at).total_seconds() / 60
                
                if time_diff > timeout_minutes:
                    if self.reset_job_to_pending(job.id):
                        reset_count += 1
            
            return reset_count
    
    def delete_job(self, job_id: str) -> bool:
        """
        Delete a job from the queue.
        
        Args:
            job_id: Job identifier
            
        Returns:
            True if deletion was successful
        """
        with self.lock:
            return self.db.delete_job(job_id)
    
    def cleanup_old_jobs(self, days: int = 30) -> int:
        """
        Clean up old completed jobs.
        
        Args:
            days: Number of days to keep completed jobs
            
        Returns:
            Number of jobs deleted
        """
        with self.lock:
            return self.db.cleanup_old_jobs(days)


class RetryManager:
    """
    Manages retry logic and scheduling for failed jobs.
    """
    
    def __init__(self, job_queue: JobQueue, base_delay: float = 2.0):
        """
        Initialize retry manager.
        
        Args:
            job_queue: JobQueue instance
            base_delay: Base delay for exponential backoff
        """
        self.job_queue = job_queue
        self.base_delay = base_delay
        self._running = False
        self._thread = None
    
    def start(self):
        """Start the retry manager background thread"""
        if not self._running:
            self._running = True
            self._thread = threading.Thread(target=self._retry_loop, daemon=True)
            self._thread.start()
    
    def stop(self):
        """Stop the retry manager"""
        self._running = False
        if self._thread:
            self._thread.join(timeout=5.0)
    
    def _retry_loop(self):
        """Background loop that processes retries"""
        while self._running:
            try:
                retry_count = self.job_queue.process_retries(self.base_delay)
                if retry_count > 0:
                    print(f"Processed {retry_count} job retries")
                
                # Also cleanup stale processing jobs
                stale_count = self.job_queue.cleanup_stale_processing_jobs()
                if stale_count > 0:
                    print(f"Reset {stale_count} stale processing jobs")
                
            except Exception as e:
                print(f"Error in retry loop: {e}")
            
            # Check every 30 seconds
            time.sleep(30)