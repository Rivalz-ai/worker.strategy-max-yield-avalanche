# Max Yield Strategy Worker - Avalanche

A worker service that automatically finds and deposits funds into liquidity pools with the highest yield (APY) on the Avalanche network. The worker continuously monitors multiple DeFi protocols, compares their yields, and automatically rebalances positions to maximize returns.

## Overview

This worker implements a maximum yield strategy for AVAX-USDC pairs on Avalanche. It:

- **Monitors multiple DeFi protocols** (Aave, Euler, Silo) to track real-time APY
- **Automatically deposits** into the pool with the highest yield
- **Rebalances positions** when a better yield opportunity is found (subject to threshold and cooldown constraints)
- **Processes user deposits and withdrawals** from Kafka events
- **Maintains position tracking** and transaction history

## Features

### Core Functionality

- **Multi-Protocol Support**: Integrates with multiple DeFi lending protocols
  - Aave
  - Euler
  - Silo

- **Automatic Yield Optimization**: 
  - Continuously monitors APY across all configured pools
  - Automatically deposits into the highest-yielding pool
  - Rebalances when yield difference exceeds threshold

- **Event-Driven Architecture**:
  - Consumes strategy events from Kafka
  - Processes user deposits and withdrawals
  - Handles rebalancing operations

- **Scheduled APY Snapshotting**:
  - Cron job periodically fetches and stores APY data from protocols
  - Maintains historical APY records for analysis

### Rebalancing Logic

The worker rebalances positions when:
1. A new pool has a higher APY than the current pool
2. The APY difference exceeds the configured threshold (default: 0.75%)
3. The cooldown period has elapsed since the last move (default: 1 week)
4. User has granted permission for the target pool

### Configuration

Key configuration parameters (in `cmd/avax-usdc/config/config.go`):

- **THRESHOLD_MOVE**: Minimum APY difference required to trigger rebalancing (default: 0.75%)
- **COOLDOWN_MOVE**: Minimum time between rebalances in minutes (default: 10080 = 1 week)
- **RebalanceInterval**: How often the worker checks for rebalancing opportunities (default: 5 minutes)
- **MAX_THREAD**: Maximum concurrent processing threads (default: 100)
- **NUM_RETRY**: Number of retry attempts for failed transactions (default: 3)

## Architecture

### Project Structure

```
.
├── cmd/
│   └── avax-usdc/          # Main entry point and configuration
├── modules/
│   └── main/
│       ├── dto/            # Data transfer objects
│       ├── queue/          # Queue management for strategy steps
│       └── service/
│           ├── protocol/   # Protocol-specific implementations
│           │   ├── aave/
│           │   ├── euler/
│           │   └── silo/
│           └── repository/ # Database operations
├── worker/                  # Worker initialization and configuration
├── handler/                 # Event handlers
├── job/                     # Cron job scheduling
└── platform/                # Shared platform utilities
```

### Key Components

1. **Worker**: Main worker instance that consumes Kafka events and processes strategies
2. **MainService**: Core business logic for deposits, withdrawals, and rebalancing
3. **Protocol Interface**: Abstraction for different DeFi protocols
4. **Queue Service**: Manages multi-step transaction queues
5. **Repository**: Database access layer for strategies and actions

## Getting Started

### Prerequisites

- Go 1.24.0 or higher
- MongoDB (for strategy and transaction storage)
- Kafka (for event consumption)
- Access to Avalanche network RPC endpoint
- Vault (for secure configuration management)

### Environment Variables

The worker requires the following environment variables (configured via Vault):

- `NODE_URL`: Avalanche network RPC endpoint
- `STRATEGY_ID`: Strategy identifier
- `COLLECT_FEE_WALLET`: Wallet address for fee collection
- `COLLECT_THRESHOLD`: Minimum threshold for fee collection
- `COLLECT_FEE_RATE`: Fee collection rate

### Running the Worker

1. **Build the application**:
   ```bash
   go build -o worker ./cmd/avax-usdc
   ```

2. **Run the worker**:
   ```bash
   ./worker
   ```

The worker will:
- Initialize connections to MongoDB, Kafka, and gRPC services
- Start consuming strategy events from Kafka
- Begin periodic APY snapshotting via cron jobs
- Process user deposits, withdrawals, and rebalancing operations

## How It Works

### Deposit Flow

1. User deposit event received from Kafka
2. If first deposit: Find pool with highest APY
3. If subsequent deposit: Deposit into the same pool as previous deposit
4. Approve token spending for all pools (for future rebalancing)
5. Execute deposit transaction
6. Update strategy state and statistics

### Rebalancing Flow

1. **Step 0 - Evaluation**:
   - Check if cooldown period has elapsed
   - Fetch current APY from all pools
   - Compare with current position's APY
   - If new pool APY > (current APY + threshold), proceed to rebalance

2. **Step 1 - Withdraw**:
   - Withdraw all funds from current pool
   - Wait for transaction confirmation

3. **Step 2 - Deposit**:
   - Deposit funds into the new highest-yield pool
   - Update position tracking

### Withdrawal Flow

1. User withdrawal event received from Kafka
2. Withdraw specified amount from current pool
3. Transfer funds to user's wallet
4. Update strategy state

## Supported Protocols

### Aave
- Pool Address: `0x794a61358d6845594f94dc1db02a252b5b4814ad`
- APY Address: `0x625e7708f30ca75bfd92586e17077590c60eb4cd`

### Euler
- Pool Address: `0x4af3abe954259fb70b97c57ebd7ac1eb822028ef`
- APY Address: `0x4af3abe954259fb70b97c57ebd7ac1eb822028ef`

### Silo
- Pool Address: `0x606fe9a70338e798a292ca22c1f28c829f24048e`
- APY Address: `0x606fe9a70338e798a292ca22c1f28c829f24048e`

## Token Configuration

- **Token**: USDC on Avalanche
- **Token Address**: `0xb97ef9ef8734c71904d8002f8b6bc66dd9c48a6e`
- **Chain ID**: 43114 (Avalanche Mainnet)
- **Asset Decimal**: 6

## Error Handling

- Failed transactions are retried up to `NUM_RETRY` times
- ThirdWeb errors are caught and user strategy status is updated to "pending"
- All errors are logged with context for debugging
- Queue items maintain state for recovery from failures

## Monitoring

The worker includes:
- Structured logging via Zap
- APM integration (Elastic APM)
- Transaction and action tracking in MongoDB
- Queue status monitoring

## Development

### Local Development

Set `ENV=local` to enable:
- Reduced rebalance intervals for testing
- Sequential processing (no concurrent execution)
- Additional debug logging

### Testing

The project includes test files for protocol interactions:
- `test_euler.go`
- `test_silo.go`
- `test_main.go`

## License

[Add your license information here]

## Contributing

[Add contribution guidelines here]
