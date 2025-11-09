"""
Job Models and State Management
"""

import json
import uuid
from datetime import datetime
from enum import Enum
from typing import Dict, Any, Optional


class JobState(Enum):
    """Job state enumeration"""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD = "dead"


class Job:
    """
    Represents a single job in the queue system.
    
    Each job contains all necessary information for execution,
    retry logic, and state tracking.
    """
    
    def __init__(self, 
                 command: str,
                 job_id: Optional[str] = None,
                 max_retries: int = 3,
                 state: JobState = JobState.PENDING,
                 attempts: int = 0,
                 created_at: Optional[datetime] = None,
                 updated_at: Optional[datetime] = None,
                 last_error: Optional[str] = None,
                 output: Optional[str] = None):
        """
        Initialize a new job.
        
        Args:
            command: Shell command to execute
            job_id: Unique identifier (auto-generated if None)
            max_retries: Maximum retry attempts before moving to DLQ
            state: Current job state
            attempts: Number of execution attempts
            created_at: Job creation timestamp
            updated_at: Last update timestamp
            last_error: Last error message
            output: Command output
        """
        self.id = job_id or str(uuid.uuid4())
        self.command = command
        self.state = state
        self.attempts = attempts
        self.max_retries = max_retries
        self.created_at = created_at or datetime.utcnow()
        self.updated_at = updated_at or datetime.utcnow()
        self.last_error = last_error
        self.output = output
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert job to dictionary format"""
        return {
            'id': self.id,
            'command': self.command,
            'state': self.state.value,
            'attempts': self.attempts,
            'max_retries': self.max_retries,
            'created_at': self.created_at.isoformat() + 'Z',
            'updated_at': self.updated_at.isoformat() + 'Z',
            'last_error': self.last_error,
            'output': self.output
        }
    
    def to_json(self) -> str:
        """Convert job to JSON string"""
        return json.dumps(self.to_dict(), indent=2)
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'Job':
        """Create job from dictionary"""
        # Parse timestamps
        created_at = datetime.fromisoformat(data['created_at'].replace('Z', '+00:00'))
        updated_at = datetime.fromisoformat(data['updated_at'].replace('Z', '+00:00'))
        
        return cls(
            command=data['command'],
            job_id=data['id'],
            max_retries=data['max_retries'],
            state=JobState(data['state']),
            attempts=data['attempts'],
            created_at=created_at,
            updated_at=updated_at,
            last_error=data.get('last_error'),
            output=data.get('output')
        )
    
    @classmethod
    def from_json(cls, json_str: str) -> 'Job':
        """Create job from JSON string"""
        data = json.loads(json_str)
        return cls.from_dict(data)
    
    def update_state(self, new_state: JobState, error: Optional[str] = None, output: Optional[str] = None):
        """Update job state and timestamp"""
        self.state = new_state
        self.updated_at = datetime.utcnow()
        
        if error:
            self.last_error = error
        
        if output:
            self.output = output
    
    def increment_attempts(self):
        """Increment the attempt counter"""
        self.attempts += 1
        self.updated_at = datetime.utcnow()
    
    def should_retry(self) -> bool:
        """Check if job should be retried"""
        return self.attempts < self.max_retries and self.state == JobState.FAILED
    
    def calculate_retry_delay(self, base: float = 2.0) -> float:
        """Calculate exponential backoff delay"""
        return base ** self.attempts
    
    def __str__(self) -> str:
        """String representation of job"""
        return f"Job({self.id}, {self.command!r}, {self.state.value}, {self.attempts}/{self.max_retries})"
    
    def __repr__(self) -> str:
        """Detailed string representation"""
        return (f"Job(id={self.id!r}, command={self.command!r}, "
                f"state={self.state.value!r}, attempts={self.attempts}, "
                f"max_retries={self.max_retries})")


class JobResult:
    """
    Represents the result of job execution.
    """
    
    def __init__(self, 
                 success: bool,
                 exit_code: int,
                 output: str = "",
                 error: str = "",
                 execution_time: float = 0.0):
        """
        Initialize job result.
        
        Args:
            success: Whether execution was successful
            exit_code: Process exit code
            output: Standard output
            error: Error output
            execution_time: Execution duration in seconds
        """
        self.success = success
        self.exit_code = exit_code
        self.output = output
        self.error = error
        self.execution_time = execution_time
    
    def __str__(self) -> str:
        status = "SUCCESS" if self.success else "FAILED"
        return f"JobResult({status}, exit_code={self.exit_code}, time={self.execution_time:.2f}s)"