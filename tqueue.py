from datetime import datetime
from enum import Enum
from typing import Optional, Dict, List
from uuid import uuid4
from pydantic import BaseModel

# Import the existing classes from your a2a.py
from telex_queue_processor.models.a2a import TaskState, AgentCapabilities
from telex_queue_processor.models.integrations import DMTask, Integration

class Stack:
    def __init__(self):
        self._items = []
    
    def push(self, item):
        self._items.append(item)
    
    def pop(self):
        if self.is_empty():
            raise IndexError("Stack is empty")
        return self._items.pop()
    
    def peek(self):
        if self.is_empty():
            raise IndexError("Stack is empty")
        return self._items[-1]
    
    def is_empty(self):
        return len(self._items) == 0
    
    def size(self):
        return len(self._items)
    
    def get_all(self):
        return self._items.copy()

class ChannelManager:
    def __init__(self):
        # channel_id -> Stack mapping
        self.channel_stacks: Dict[str, Stack] = {}
        
    def create_channel(self, channel_id: str = None) -> str:
        if channel_id is None:
            channel_id = uuid4().hex
        self.channel_stacks[channel_id] = Stack()
        return channel_id
    
    def get_channel_stack(self, channel_id: str) -> Stack:
        if channel_id not in self.channel_stacks:
            raise ValueError(f"Channel {channel_id} not found")
        return self.channel_stacks[channel_id]
    
    def add_task_to_channel(self, task: DMTask):
        if task.channel_id not in self.channel_stacks:
            self.create_channel(task.channel_id)
        self.channel_stacks[task.channel_id].push(task)
    
    def get_channel_top_task(self, channel_id: str) -> Optional[DMTask]:
        try:
            stack = self.get_channel_stack(channel_id)
            return stack.peek() if not stack.is_empty() else None
        except ValueError:
            return None

# Task State Management Functions
def blocking_task_state(dm_task: DMTask) -> List[TaskState]:
    """Returns states that block new task creation in a channel"""
    if dm_task.supports_push_notification:
        return []  # Push notifications mean no blocking states
    return [TaskState.submitted, TaskState.working]

def paused_task_state(dm_task: DMTask) -> List[TaskState]:
    """Returns states where new messages continue existing task"""
    if dm_task.supports_push_notification:
        return [TaskState.submitted, TaskState.working, TaskState.auth_required, TaskState.input_required]
    return [TaskState.auth_required, TaskState.input_required]

class TaskPoller:
    def __init__(self, channel_manager: ChannelManager):
        self.channel_manager = channel_manager
        self.polling_intervals = {
            TaskState.submitted: 5,  # Poll every 5 seconds
            TaskState.working: 10,   # Poll every 10 seconds
        }
        self.max_poll_attempts = 100
        self.poll_count = {}  # channel_id -> attempt count
    
    def should_poll_channel(self, channel_id: str) -> bool:
        """Check if channel needs polling due to blocking task"""
        current_task = self.channel_manager.get_channel_top_task(channel_id)
        if current_task is None:
            return False
        
        blocking_states = blocking_task_state(current_task)
        return current_task.state in blocking_states
    
    def get_polling_interval(self, channel_id: str) -> int:
        """Get polling interval based on current task state"""
        current_task = self.channel_manager.get_channel_top_task(channel_id)
        if current_task is None:
            return 0
        
        return self.polling_intervals.get(current_task.state, 30)  # Default 30 seconds
    
    def poll_task_status(self, channel_id: str) -> dict:
        """Simulate polling a task for status updates"""
        current_task = self.channel_manager.get_channel_top_task(channel_id)
        if current_task is None:
            return {"status": "no_task", "action": "stop_polling"}
        
        # Initialize poll count for this channel
        if channel_id not in self.poll_count:
            self.poll_count[channel_id] = 0
        
        self.poll_count[channel_id] += 1
        poll_attempt = self.poll_count[channel_id]
        
        # Simulate task state progression (this would be actual API calls in real system)
        simulated_new_state = self._simulate_task_progression(current_task, poll_attempt)
        
        if simulated_new_state != current_task.state:
            # Task state changed - update it
            current_task.state = simulated_new_state
            self._reset_poll_count(channel_id)
            
            return {
                "status": "state_changed",
                "old_state": current_task.state,
                "new_state": simulated_new_state,
                "task_id": current_task.task_id,
                "action": "continue_monitoring" if self.should_poll_channel(channel_id) else "stop_polling"
            }
        
        # Check if we've exceeded max attempts
        if poll_attempt >= self.max_poll_attempts:
            current_task.state = TaskState.failed
            self._reset_poll_count(channel_id)
            
            return {
                "status": "timeout",
                "task_id": current_task.task_id,
                "message": f"Task {current_task.task_id} failed after {poll_attempt} polling attempts",
                "action": "stop_polling"
            }
        
        return {
            "status": "no_change",
            "task_id": current_task.task_id,
            "current_state": current_task.state,
            "poll_attempt": poll_attempt,
            "next_poll_in": self.get_polling_interval(channel_id),
            "action": "continue_polling"
        }
    
    def _simulate_task_progression(self, task: DMTask, poll_attempt: int) -> TaskState:
        """Simulate how tasks progress through states (replace with real API calls)"""
        import random
        
        # Simulate state transitions based on poll attempts and randomness
        if task.state == TaskState.submitted:
            if poll_attempt > 3 and random.random() > 0.7:
                return TaskState.working
            elif poll_attempt > 10 and random.random() > 0.9:
                return TaskState.auth_required
                
        elif task.state == TaskState.working:
            if poll_attempt > 5 and random.random() > 0.6:
                return random.choice([TaskState.completed, TaskState.input_required])
            elif poll_attempt > 15 and random.random() > 0.8:
                return TaskState.failed
        
        return task.state  # No state change
    
    def _reset_poll_count(self, channel_id: str):
        """Reset polling count when task state changes"""
        if channel_id in self.poll_count:
            del self.poll_count[channel_id]
    
    def get_channels_requiring_polling(self) -> List[str]:
        """Get all channels that currently require polling"""
        polling_channels = []
        for channel_id in self.channel_manager.channel_stacks.keys():
            if self.should_poll_channel(channel_id):
                polling_channels.append(channel_id)
        return polling_channels
    
    def get_polling_summary(self) -> dict:
        """Get summary of all polling activities"""
        polling_channels = self.get_channels_requiring_polling()
        summary = {
            "total_channels_polling": len(polling_channels),
            "channels": {}
        }
        
        for channel_id in polling_channels:
            current_task = self.channel_manager.get_channel_top_task(channel_id)
            poll_count = self.poll_count.get(channel_id, 0)
            
            summary["channels"][channel_id] = {
                "task_id": current_task.task_id,
                "current_state": current_task.state,
                "poll_attempts": poll_count,
                "next_poll_in": self.get_polling_interval(channel_id),
                "supports_push": current_task.supports_push_notification
            }
        
        return summary

class TaskProcessor:
    def __init__(self, channel_manager: ChannelManager):
        self.channel_manager = channel_manager
        self.poller = TaskPoller(channel_manager)
    
    def can_create_new_task(self, channel_id: str) -> bool:
        """Check if channel can accept new tasks (not blocked)"""
        current_task = self.channel_manager.get_channel_top_task(channel_id)
        if current_task is None:
            return True
        
        blocking_states = blocking_task_state(current_task)
        return current_task.state not in blocking_states
    
    def should_continue_existing_task(self, channel_id: str) -> bool:
        """Check if new message should continue existing task (paused)"""
        current_task = self.channel_manager.get_channel_top_task(channel_id)
        if current_task is None:
            return False
        
        paused_states = paused_task_state(current_task)
        return current_task.state in paused_states
    
    def process_incoming_message(self, channel_id: str, message_content: str):
        """Process incoming message based on channel state"""
        if self.should_continue_existing_task(channel_id):
            return self._continue_existing_task(channel_id, message_content)
        elif self.can_create_new_task(channel_id):
            return self._create_new_task(channel_id, message_content)
        else:
            return self._reject_message_channel_blocked(channel_id)
    
    def _continue_existing_task(self, channel_id: str, message_content: str):
        current_task = self.channel_manager.get_channel_top_task(channel_id)
        return {
            "action": "continue_task",
            "task_id": current_task.task_id,
            "message": f"Continuing task {current_task.task_id} with: {message_content}"
        }
    
    def _create_new_task(self, channel_id: str, message_content: str):
        return {
            "action": "create_new_task",
            "message": f"Creating new task for channel {channel_id} with: {message_content}"
        }
    
    def _reject_message_channel_blocked(self, channel_id: str):
        current_task = self.channel_manager.get_channel_top_task(channel_id)
        return {
            "action": "rejected_blocked",
            "message": f"Channel {channel_id} blocked by task {current_task.task_id} in state {current_task.state}",
            "requires_polling": True,
            "polling_interval": self.poller.get_polling_interval(channel_id)
        }

def main():
    # Initialize the system
    channel_manager = ChannelManager()
    task_processor = TaskProcessor(channel_manager)
    poller = task_processor.poller
    
    # Create channels
    channel_1 = channel_manager.create_channel()  # With push notifications
    channel_2 = channel_manager.create_channel()  # Without push notifications
    channel_3 = channel_manager.create_channel()  # Mixed scenarios
    
    print("=== MULTI-CHANNEL TASK MANAGEMENT SIMULATION ===\n")
    
    # Create sample integrations
    integration_1 = Integration(
        id="integration_1",
        json_url="https://api.example.com/agent1",
        channel_id=channel_1,
        org_id="org_1"
    )
    
    integration_2 = Integration(
        id="integration_2", 
        json_url="https://api.example.com/agent2",
        channel_id=channel_2,
        org_id="org_2"
    )
    
    # Scenario 1: Channel with push notifications
    task_1 = DMTask(
        task_id="task_001",
        state=TaskState.submitted,
        agent=integration_1,
        return_url="https://callback.example.com/task_001",
        channel_id=channel_1,
        org_id="org_1",
        supports_push_notification=True
    )
    
    # Scenario 2: Channel without push notifications (WILL REQUIRE POLLING)
    task_2 = DMTask(
        task_id="task_002",
        state=TaskState.working,
        agent=integration_2,
        return_url="https://callback.example.com/task_002",
        channel_id=channel_2,
        org_id="org_2",
        supports_push_notification=False
    )
    
    # Scenario 3: Auth required task
    task_3 = DMTask(
        task_id="task_003",
        state=TaskState.auth_required,
        agent=integration_1,
        return_url="https://callback.example.com/task_003",
        channel_id=channel_3,
        org_id="org_1",
        supports_push_notification=False
    )
    
    # Add tasks to channels
    channel_manager.add_task_to_channel(task_1)
    channel_manager.add_task_to_channel(task_2)
    channel_manager.add_task_to_channel(task_3)
    
    # Test different scenarios
    print("📋 CURRENT CHANNEL STATES:")
    print(f"Channel 1 ({channel_1}): {task_1.state} (Push: {task_1.supports_push_notification})")
    print(f"Channel 2 ({channel_2}): {task_2.state} (Push: {task_2.supports_push_notification})")
    print(f"Channel 3 ({channel_3}): {task_3.state} (Push: {task_3.supports_push_notification})")
    print()
    
    # Test message processing
    scenarios = [
        (channel_1, "New message for channel 1"),
        (channel_2, "New message for channel 2"),
        (channel_3, "Authentication provided"),
        (channel_1, "Another message for channel 1"),
    ]
    
    print("📨 MESSAGE PROCESSING RESULTS:")
    for channel_id, message in scenarios:
        result = task_processor.process_incoming_message(channel_id, message)
        print(f"Channel {channel_id[:8]}... | {message[:30]}... | {result['action']}")
        if result.get('requires_polling'):
            print(f"  ⚠️  Requires polling every {result.get('polling_interval', 'N/A')} seconds")
    
    print("\n🔄 POLLING SYSTEM ANALYSIS:")
    polling_summary = poller.get_polling_summary()
    print(f"Channels requiring polling: {polling_summary['total_channels_polling']}")
    
    for channel_id, info in polling_summary['channels'].items():
        print(f"  Channel {channel_id[:8]}...:")
        print(f"    Task: {info['task_id']} | State: {info['current_state']}")
        print(f"    Poll attempts: {info['poll_attempts']} | Next poll in: {info['next_poll_in']}s")
        print()
    
    # Simulate polling cycles
    print("🔄 SIMULATING POLLING CYCLES:")
    channels_to_poll = poller.get_channels_requiring_polling()
    
    for channel_id in channels_to_poll[:2]:  # Limit to first 2 for demo
        print(f"\nPolling channel {channel_id[:8]}...:")
        
        for cycle in range(5):  # Simulate 5 polling cycles
            result = poller.poll_task_status(channel_id)
            print(f"  Cycle {cycle + 1}: {result['status']} | {result.get('message', result.get('task_id', ''))}")
            
            if result['action'] == 'stop_polling':
                print(f"    → Stopping polling for channel {channel_id[:8]}...")
                break
            elif result['action'] == 'continue_monitoring':
                print(f"    → Task state changed, continuing monitoring...")
    
    print("\n🔄 TASK STATE ANALYSIS:")
    all_channels = [channel_1, channel_2, channel_3]
    for channel_id in all_channels:
        current_task = channel_manager.get_channel_top_task(channel_id)
        if current_task:
            blocking_states = blocking_task_state(current_task)
            paused_states = paused_task_state(current_task)
            
            is_blocking = current_task.state in blocking_states
            is_paused = current_task.state in paused_states
            needs_polling = poller.should_poll_channel(channel_id)
            
            print(f"Channel {channel_id[:8]}...:")
            print(f"  Task: {current_task.task_id} | State: {current_task.state}")
            print(f"  Push Notifications: {current_task.supports_push_notification}")
            print(f"  Blocking: {is_blocking} | Paused: {is_paused} | Needs Polling: {needs_polling}")
            print(f"  Can create new task: {task_processor.can_create_new_task(channel_id)}")
            print(f"  Should continue existing: {task_processor.should_continue_existing_task(channel_id)}")
            if needs_polling:
                print(f"  Polling interval: {poller.get_polling_interval(channel_id)}s")
            print()

if __name__ == "__main__":
    main()