"""
Command Line Interface for QueueCTL
Provides all CLI commands for job queue management.
"""

import argparse
import json
import sys
import time
from typing import Optional

from models import Job, JobState
from queue import JobQueue, RetryManager
from worker import WorkerManager
from config import get_config


def format_job_table(jobs):
    """Format jobs as a table"""
    if not jobs:
        return "No jobs found."
    
    # Table headers
    headers = ["ID", "Command", "State", "Attempts", "Created", "Updated"]
    
    # Calculate column widths
    widths = [len(h) for h in headers]
    
    for job in jobs:
        row_data = [
            job.id[:8] + "..." if len(job.id) > 8 else job.id,
            job.command[:30] + "..." if len(job.command) > 30 else job.command,
            job.state.value,
            f"{job.attempts}/{job.max_retries}",
            job.created_at.strftime("%m-%d %H:%M"),
            job.updated_at.strftime("%m-%d %H:%M")
        ]
        
        for i, data in enumerate(row_data):
            widths[i] = max(widths[i], len(str(data)))
    
    # Build table
    separator = "+" + "+".join("-" * (w + 2) for w in widths) + "+"
    header_row = "|" + "|".join(f" {h:<{widths[i]}} " for i, h in enumerate(headers)) + "|"
    
    result = [separator, header_row, separator]
    
    for job in jobs:
        row_data = [
            job.id[:8] + "..." if len(job.id) > 8 else job.id,
            job.command[:30] + "..." if len(job.command) > 30 else job.command,
            job.state.value,
            f"{job.attempts}/{job.max_retries}",
            job.created_at.strftime("%m-%d %H:%M"),
            job.updated_at.strftime("%m-%d %H:%M")
        ]
        
        data_row = "|" + "|".join(f" {str(data):<{widths[i]}} " for i, data in enumerate(row_data)) + "|"
        result.append(data_row)
    
    result.append(separator)
    return "\n".join(result)


class CLI:
    """Main CLI class that handles all commands"""
    
    def __init__(self):
        self.config = get_config()
        self.job_queue = JobQueue(self.config.get('db_path'))
        self.worker_manager = WorkerManager(self.job_queue)
        self.retry_manager = RetryManager(self.job_queue, self.config.get('backoff_base'))
    
    def enqueue_command(self, args):
        """Handle enqueue command"""
        try:
            # Parse job data
            if args.job_data.startswith('{'):
                # JSON format
                job_data = json.loads(args.job_data)
                command = job_data.get('command')
                job_id = job_data.get('id')
                max_retries = job_data.get('max_retries', self.config.get('max_retries'))
            else:
                # Simple command string
                command = args.job_data
                job_id = args.id
                max_retries = args.max_retries or self.config.get('max_retries')
            
            if not command:
                print("Error: Command is required")
                return 1
            
            job = self.job_queue.enqueue(command, max_retries, job_id)
            print(f"Job enqueued successfully:")
            print(f"  ID: {job.id}")
            print(f"  Command: {job.command}")
            print(f"  Max Retries: {job.max_retries}")
            print(f"  State: {job.state.value}")
            
            return 0
            
        except json.JSONDecodeError:
            print("Error: Invalid JSON format")
            return 1
        except Exception as e:
            print(f"Error enqueueing job: {e}")
            return 1
    
    def worker_command(self, args):
        """Handle worker commands"""
        if args.action == 'start':
            count = args.count or self.config.get('worker_count')
            max_exec_time = args.timeout or self.config.get('max_execution_time')
            
            # Start retry manager if not already running
            self.retry_manager.start()
            
            worker_ids = self.worker_manager.start_workers(count, max_exec_time)
            
            if args.daemon:
                print(f"Started {count} workers in daemon mode")
                try:
                    self.worker_manager.wait_for_workers()
                except KeyboardInterrupt:
                    print("\nShutdown requested")
                finally:
                    self.retry_manager.stop()
            else:
                print(f"Started {count} workers: {', '.join(worker_ids)}")
            
            return 0
            
        elif args.action == 'stop':
            self.worker_manager.stop_all_workers(args.timeout or 30)
            self.retry_manager.stop()
            return 0
            
        elif args.action == 'status':
            workers = self.worker_manager.get_worker_status()
            if not workers:
                print("No active workers")
                return 0
            
            print(f"Active Workers ({len(workers)}):")
            print("=" * 50)
            
            for worker_id, status in workers.items():
                uptime = f"{status['uptime_seconds']:.0f}s" if status['uptime_seconds'] else "N/A"
                current_job = status['current_job'] or "idle"
                
                print(f"Worker: {worker_id}")
                print(f"  Status: {'Running' if status['running'] else 'Stopped'}")
                print(f"  Uptime: {uptime}")
                print(f"  Jobs Processed: {status['jobs_processed']}")
                print(f"  Success Rate: {status['jobs_succeeded']}/{status['jobs_processed']}")
                print(f"  Current Job: {current_job}")
                print()
            
            return 0
        
        else:
            print(f"Unknown worker action: {args.action}")
            return 1
    
    def status_command(self, args):
        """Handle status command"""
        status = self.job_queue.get_status()
        workers = self.worker_manager.get_worker_status()
        
        print("QueueCTL Status")
        print("=" * 40)
        print(f"Total Jobs: {status['total_jobs']}")
        print(f"Active Workers: {len(workers)}")
        print()
        
        print("Job Counts by State:")
        for state, count in status['job_counts'].items():
            print(f"  {state:12} : {count}")
        
        if args.verbose and workers:
            print("\nWorker Details:")
            for worker_id, worker_status in workers.items():
                uptime = f"{worker_status['uptime_seconds']:.0f}s" if worker_status['uptime_seconds'] else "N/A"
                print(f"  {worker_id}: {worker_status['jobs_processed']} jobs, uptime {uptime}")
        
        return 0
    
    def list_command(self, args):
        """Handle list command"""
        state_filter = None
        if args.state:
            try:
                state_filter = JobState(args.state)
            except ValueError:
                print(f"Error: Invalid state '{args.state}'. Valid states: {[s.value for s in JobState]}")
                return 1
        
        jobs = self.job_queue.list_jobs(state_filter, args.limit)
        
        if args.json:
            job_data = [job.to_dict() for job in jobs]
            print(json.dumps(job_data, indent=2))
        else:
            print(format_job_table(jobs))
        
        return 0
    
    def dlq_command(self, args):
        """Handle Dead Letter Queue commands"""
        if args.action == 'list':
            dlq_jobs = self.job_queue.get_dlq_jobs()
            
            if args.json:
                job_data = [job.to_dict() for job in dlq_jobs]
                print(json.dumps(job_data, indent=2))
            else:
                if dlq_jobs:
                    print(f"Dead Letter Queue ({len(dlq_jobs)} jobs):")
                    print(format_job_table(dlq_jobs))
                else:
                    print("Dead Letter Queue is empty")
            
            return 0
            
        elif args.action == 'retry':
            if not args.job_id:
                print("Error: Job ID is required for retry")
                return 1
            
            success = self.job_queue.retry_dlq_job(args.job_id)
            if success:
                print(f"Job {args.job_id} moved back to pending queue")
            else:
                print(f"Failed to retry job {args.job_id} (job not found or not in DLQ)")
                return 1
            
            return 0
            
        elif args.action == 'clear':
            dlq_jobs = self.job_queue.get_dlq_jobs()
            count = 0
            
            for job in dlq_jobs:
                if self.job_queue.delete_job(job.id):
                    count += 1
            
            print(f"Cleared {count} jobs from Dead Letter Queue")
            return 0
        
        else:
            print(f"Unknown DLQ action: {args.action}")
            return 1
    
    def config_command(self, args):
        """Handle configuration commands"""
        if args.action == 'show':
            self.config.print_config()
            return 0
            
        elif args.action == 'set':
            if not args.key or args.value is None:
                print("Error: Both key and value are required for set")
                return 1
            
            # Convert value to appropriate type
            value = args.value
            if args.key in ['max_retries', 'max_execution_time', 'worker_count', 'cleanup_days', 'retry_check_interval', 'stale_job_timeout']:
                try:
                    value = int(value)
                except ValueError:
                    print(f"Error: {args.key} requires an integer value")
                    return 1
            elif args.key == 'backoff_base':
                try:
                    value = float(value)
                except ValueError:
                    print(f"Error: {args.key} requires a numeric value")
                    return 1
            
            success = self.config.set(args.key, value)
            if success:
                print(f"Configuration updated: {args.key} = {value}")
            else:
                print(f"Failed to update configuration: {args.key} = {value}")
                return 1
            
            return 0
            
        elif args.action == 'reset':
            success = self.config.reset_to_defaults()
            if success:
                print("Configuration reset to defaults")
            else:
                print("Failed to reset configuration")
                return 1
            
            return 0
        
        else:
            print(f"Unknown config action: {args.action}")
            return 1
    
    def cleanup_command(self, args):
        """Handle cleanup command"""
        days = args.days or self.config.get('cleanup_days')
        count = self.job_queue.cleanup_old_jobs(days)
        print(f"Cleaned up {count} completed jobs older than {days} days")
        return 0


def create_parser():
    """Create argument parser"""
    parser = argparse.ArgumentParser(
        description="QueueCTL - Background Job Queue System",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Enqueue a simple job
  queuectl enqueue "echo 'Hello World'"
  
  # Enqueue a job with JSON
  queuectl enqueue '{"id":"job1","command":"sleep 2","max_retries":5}'
  
  # Start workers
  queuectl worker start --count 3 --daemon
  
  # Check status
  queuectl status
  
  # List pending jobs
  queuectl list --state pending
  
  # Check Dead Letter Queue
  queuectl dlq list
  
  # Configure max retries
  queuectl config set max_retries 5
        """
    )
    
    subparsers = parser.add_subparsers(dest='command', help='Available commands')
    
    # Enqueue command
    enqueue_parser = subparsers.add_parser('enqueue', help='Add a job to the queue')
    enqueue_parser.add_argument('job_data', help='Job command or JSON data')
    enqueue_parser.add_argument('--id', help='Custom job ID')
    enqueue_parser.add_argument('--max-retries', type=int, help='Maximum retry attempts')
    
    # Worker commands
    worker_parser = subparsers.add_parser('worker', help='Manage workers')
    worker_subparsers = worker_parser.add_subparsers(dest='action', help='Worker actions')
    
    # Worker start
    start_parser = worker_subparsers.add_parser('start', help='Start workers')
    start_parser.add_argument('--count', type=int, help='Number of workers to start')
    start_parser.add_argument('--timeout', type=int, help='Job execution timeout in seconds')
    start_parser.add_argument('--daemon', action='store_true', help='Run in daemon mode')
    
    # Worker stop
    stop_parser = worker_subparsers.add_parser('stop', help='Stop workers')
    stop_parser.add_argument('--timeout', type=int, default=30, help='Shutdown timeout in seconds')
    
    # Worker status
    worker_subparsers.add_parser('status', help='Show worker status')
    
    # Status command
    status_parser = subparsers.add_parser('status', help='Show queue status')
    status_parser.add_argument('--verbose', '-v', action='store_true', help='Show detailed information')
    
    # List command
    list_parser = subparsers.add_parser('list', help='List jobs')
    list_parser.add_argument('--state', help='Filter by job state')
    list_parser.add_argument('--limit', type=int, help='Maximum number of jobs to show')
    list_parser.add_argument('--json', action='store_true', help='Output in JSON format')
    
    # DLQ commands
    dlq_parser = subparsers.add_parser('dlq', help='Manage Dead Letter Queue')
    dlq_subparsers = dlq_parser.add_subparsers(dest='action', help='DLQ actions')
    
    # DLQ list
    dlq_list_parser = dlq_subparsers.add_parser('list', help='List jobs in DLQ')
    dlq_list_parser.add_argument('--json', action='store_true', help='Output in JSON format')
    
    # DLQ retry
    dlq_retry_parser = dlq_subparsers.add_parser('retry', help='Retry a job from DLQ')
    dlq_retry_parser.add_argument('job_id', help='Job ID to retry')
    
    # DLQ clear
    dlq_subparsers.add_parser('clear', help='Clear all jobs from DLQ')
    
    # Config commands
    config_parser = subparsers.add_parser('config', help='Manage configuration')
    config_subparsers = config_parser.add_subparsers(dest='action', help='Config actions')
    
    # Config show
    config_subparsers.add_parser('show', help='Show current configuration')
    
    # Config set
    set_parser = config_subparsers.add_parser('set', help='Set configuration value')
    set_parser.add_argument('key', help='Configuration key')
    set_parser.add_argument('value', help='Configuration value')
    
    # Config reset
    config_subparsers.add_parser('reset', help='Reset configuration to defaults')
    
    # Cleanup command
    cleanup_parser = subparsers.add_parser('cleanup', help='Clean up old completed jobs')
    cleanup_parser.add_argument('--days', type=int, help='Keep jobs newer than N days')
    
    return parser


def main():
    """Main CLI entry point"""
    parser = create_parser()
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return 1
    
    try:
        cli = CLI()
        
        if args.command == 'enqueue':
            return cli.enqueue_command(args)
        elif args.command == 'worker':
            return cli.worker_command(args)
        elif args.command == 'status':
            return cli.status_command(args)
        elif args.command == 'list':
            return cli.list_command(args)
        elif args.command == 'dlq':
            return cli.dlq_command(args)
        elif args.command == 'config':
            return cli.config_command(args)
        elif args.command == 'cleanup':
            return cli.cleanup_command(args)
        else:
            print(f"Unknown command: {args.command}")
            return 1
            
    except KeyboardInterrupt:
        print("\nOperation cancelled")
        return 1
    except Exception as e:
        print(f"Error: {e}")
        return 1


if __name__ == '__main__':
    sys.exit(main())