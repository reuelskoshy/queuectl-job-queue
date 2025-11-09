"""
Database and Persistence Layer
Handles job storage with SQLite for persistence across restarts.
"""

import sqlite3
import threading
import os
from typing import List, Optional, Dict, Any
from contextlib import contextmanager
from datetime import datetime

from models import Job, JobState


class Database:
    """
    SQLite database manager for job persistence.
    
    Provides thread-safe operations for storing and retrieving jobs
    with proper locking mechanisms to prevent race conditions.
    """
    
    def __init__(self, db_path: str = "queuectl.db"):
        """
        Initialize database connection.
        
        Args:
            db_path: Path to SQLite database file
        """
        self.db_path = db_path
        self.lock = threading.RLock()
        self._init_database()
    
    def _init_database(self):
        """Initialize database schema"""
        with self.get_connection() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    command TEXT NOT NULL,
                    state TEXT NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_retries INTEGER NOT NULL DEFAULT 3,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    last_error TEXT,
                    output TEXT
                )
            """)
            
            # Create indexes for better performance
            conn.execute("CREATE INDEX IF NOT EXISTS idx_state ON jobs(state)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_created_at ON jobs(created_at)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_updated_at ON jobs(updated_at)")
            
            conn.commit()
    
    @contextmanager
    def get_connection(self):
        """Get thread-safe database connection"""
        with self.lock:
            conn = sqlite3.connect(
                self.db_path,
                timeout=30.0,
                check_same_thread=False
            )
            conn.row_factory = sqlite3.Row
            try:
                yield conn
            finally:
                conn.close()
    
    def save_job(self, job: Job) -> bool:
        """
        Save or update a job in the database.
        
        Args:
            job: Job instance to save
            
        Returns:
            True if operation was successful
        """
        try:
            with self.get_connection() as conn:
                conn.execute("""
                    INSERT OR REPLACE INTO jobs (
                        id, command, state, attempts, max_retries,
                        created_at, updated_at, last_error, output
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    job.id,
                    job.command,
                    job.state.value,
                    job.attempts,
                    job.max_retries,
                    job.created_at.isoformat(),
                    job.updated_at.isoformat(),
                    job.last_error,
                    job.output
                ))
                conn.commit()
                return True
        except sqlite3.Error as e:
            print(f"Database error saving job {job.id}: {e}")
            return False
    
    def get_job(self, job_id: str) -> Optional[Job]:
        """
        Retrieve a job by ID.
        
        Args:
            job_id: Unique job identifier
            
        Returns:
            Job instance or None if not found
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.execute(
                    "SELECT * FROM jobs WHERE id = ?",
                    (job_id,)
                )
                row = cursor.fetchone()
                
                if row:
                    return self._row_to_job(row)
                return None
                
        except sqlite3.Error as e:
            print(f"Database error retrieving job {job_id}: {e}")
            return None
    
    def get_jobs_by_state(self, state: JobState, limit: Optional[int] = None) -> List[Job]:
        """
        Retrieve jobs by state.
        
        Args:
            state: Job state to filter by
            limit: Maximum number of jobs to return
            
        Returns:
            List of Job instances
        """
        try:
            with self.get_connection() as conn:
                query = "SELECT * FROM jobs WHERE state = ? ORDER BY created_at"
                params = [state.value]
                
                if limit:
                    query += " LIMIT ?"
                    params.append(limit)
                
                cursor = conn.execute(query, params)
                rows = cursor.fetchall()
                
                return [self._row_to_job(row) for row in rows]
                
        except sqlite3.Error as e:
            print(f"Database error retrieving jobs by state {state.value}: {e}")
            return []
    
    def get_next_pending_job(self) -> Optional[Job]:
        """
        Get the next pending job and mark it as processing.
        
        This operation is atomic to prevent race conditions
        between multiple workers.
        
        Returns:
            Job instance or None if no pending jobs
        """
        try:
            with self.get_connection() as conn:
                # Use a transaction to atomically get and update
                conn.execute("BEGIN IMMEDIATE")
                
                cursor = conn.execute("""
                    SELECT * FROM jobs 
                    WHERE state = ? 
                    ORDER BY created_at 
                    LIMIT 1
                """, (JobState.PENDING.value,))
                
                row = cursor.fetchone()
                if not row:
                    conn.rollback()
                    return None
                
                # Mark as processing
                job = self._row_to_job(row)
                job.update_state(JobState.PROCESSING)
                
                conn.execute("""
                    UPDATE jobs 
                    SET state = ?, updated_at = ? 
                    WHERE id = ?
                """, (
                    JobState.PROCESSING.value,
                    job.updated_at.isoformat(),
                    job.id
                ))
                
                conn.commit()
                return job
                
        except sqlite3.Error as e:
            print(f"Database error getting next pending job: {e}")
            return None
    
    def update_job_state(self, job_id: str, state: JobState, 
                        error: Optional[str] = None, 
                        output: Optional[str] = None,
                        increment_attempts: bool = False) -> bool:
        """
        Update job state and related fields.
        
        Args:
            job_id: Job identifier
            state: New job state
            error: Error message (if any)
            output: Job output (if any)
            increment_attempts: Whether to increment attempt counter
            
        Returns:
            True if update was successful
        """
        try:
            with self.get_connection() as conn:
                # Get current job data
                cursor = conn.execute("SELECT attempts FROM jobs WHERE id = ?", (job_id,))
                row = cursor.fetchone()
                if not row:
                    return False
                
                attempts = row['attempts']
                if increment_attempts:
                    attempts += 1
                
                conn.execute("""
                    UPDATE jobs 
                    SET state = ?, updated_at = ?, last_error = ?, output = ?, attempts = ?
                    WHERE id = ?
                """, (
                    state.value,
                    datetime.utcnow().isoformat(),
                    error,
                    output,
                    attempts,
                    job_id
                ))
                
                conn.commit()
                return True
                
        except sqlite3.Error as e:
            print(f"Database error updating job {job_id}: {e}")
            return False
    
    def get_job_counts(self) -> Dict[str, int]:
        """
        Get count of jobs by state.
        
        Returns:
            Dictionary mapping state names to counts
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.execute("""
                    SELECT state, COUNT(*) as count 
                    FROM jobs 
                    GROUP BY state
                """)
                rows = cursor.fetchall()
                
                counts = {state.value: 0 for state in JobState}
                for row in rows:
                    counts[row['state']] = row['count']
                
                return counts
                
        except sqlite3.Error as e:
            print(f"Database error getting job counts: {e}")
            return {state.value: 0 for state in JobState}
    
    def delete_job(self, job_id: str) -> bool:
        """
        Delete a job from the database.
        
        Args:
            job_id: Job identifier
            
        Returns:
            True if deletion was successful
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.execute("DELETE FROM jobs WHERE id = ?", (job_id,))
                conn.commit()
                return cursor.rowcount > 0
                
        except sqlite3.Error as e:
            print(f"Database error deleting job {job_id}: {e}")
            return False
    
    def get_failed_jobs_ready_for_retry(self, base_delay: float = 2.0) -> List[Job]:
        """
        Get failed jobs that are ready for retry based on exponential backoff.
        
        Args:
            base_delay: Base delay for exponential backoff calculation
            
        Returns:
            List of jobs ready for retry
        """
        try:
            jobs = self.get_jobs_by_state(JobState.FAILED)
            ready_jobs = []
            current_time = datetime.utcnow()
            
            for job in jobs:
                if job.should_retry():
                    delay_seconds = job.calculate_retry_delay(base_delay)
                    time_since_update = (current_time - job.updated_at).total_seconds()
                    
                    if time_since_update >= delay_seconds:
                        ready_jobs.append(job)
            
            return ready_jobs
            
        except Exception as e:
            print(f"Error getting jobs ready for retry: {e}")
            return []
    
    def _row_to_job(self, row) -> Job:
        """Convert database row to Job instance"""
        return Job(
            command=row['command'],
            job_id=row['id'],
            max_retries=row['max_retries'],
            state=JobState(row['state']),
            attempts=row['attempts'],
            created_at=datetime.fromisoformat(row['created_at']),
            updated_at=datetime.fromisoformat(row['updated_at']),
            last_error=row['last_error'],
            output=row['output']
        )
    
    def cleanup_old_jobs(self, days: int = 30) -> int:
        """
        Clean up completed jobs older than specified days.
        
        Args:
            days: Number of days to keep completed jobs
            
        Returns:
            Number of jobs deleted
        """
        try:
            cutoff_date = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
            cutoff_date = cutoff_date.replace(day=cutoff_date.day - days)
            
            with self.get_connection() as conn:
                cursor = conn.execute("""
                    DELETE FROM jobs 
                    WHERE state = ? AND updated_at < ?
                """, (JobState.COMPLETED.value, cutoff_date.isoformat()))
                
                conn.commit()
                return cursor.rowcount
                
        except sqlite3.Error as e:
            print(f"Database error during cleanup: {e}")
            return 0