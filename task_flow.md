# Task Flow 

# Task Submission

Client
 ↓
POST /tasks
 ↓
Task Created
 ↓
Stored in Redis Stream

# Task Processing

Worker
 ↓
Reads Stream
 ↓
Checks Dependencies

 ├── Pending Dependency
 │       ↓
 │    Wait
 │
 └── Dependencies Completed
         ↓
      Execute Task
         ↓
    Mark Completed

# Failure Flow

Task Failure
 ↓
Retry Mechanism
 ↓
Maximum Retries Reached
 ↓
Task Failed

# Dependency Failure

Task A Failed
 ↓
Dependent Task B Failed
 ↓
Dependent Task C Failed