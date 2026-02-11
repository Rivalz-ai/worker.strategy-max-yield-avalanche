package dto

import (
	"time"

	"go.mongodb.org/mongo-driver/bson/primitive"
)

type APYHistory struct {
	ID           primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	TokenAddress string             `json:"token_address" bson:"tokenAddress,omitempty"`
	PoolName     string             `json:"pool_name" bson:"poolName,omitempty"`
	PoolAddress  string             `json:"pool_address" bson:"poolAddress,omitempty"`
	APYSupply    float64            `json:"apy_supply" bson:"apySupply,omitempty"`
	APYBorrow    float64            `json:"apy_borrow" bson:"apyBorrow,omitempty"`
	Protocol     string             `json:"protocol_name" bson:"protocolName,omitempty"`
	ChainId      int                `json:"chain_id" bson:"chainId,omitempty"`
	CreatedAt    *time.Time         `json:"created_at" bson:"createdAt,omitempty"`
}

type Strategy struct {
	ID          primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	Name        string             `json:"name" bson:"name"`
	Type        string             `json:"type" bson:"type"`
	Description string             `json:"description" bson:"description"`
	IsActive    bool               `json:"is_active" bson:"isActive"`
	CreatedAt   *time.Time         `json:"created_at" bson:"createdAt"`
	UpdatedAt   *time.Time         `json:"updated_at" bson:"updatedAt"`
	Title       string             `json:"title" bson:"title"`
	Assets      []string           `json:"assets" bson:"assets"`
	Protocols   []string           `json:"protocols" bson:"protocols"`
	Logo        string             `json:"logo" bson:"logo"`
	Status      string             `json:"status" bson:"status"`
	ChainId     int                `json:"chain_id" bson:"chainId"`
	FeeToken    *FeeToken          `json:"fee_token" bson:"feeToken"`
}
type FeeToken struct {
	Address string `json:"address" bson:"address"`
	ChainId int    `json:"chain_id" bson:"chainId"`
}
type StrategyStep struct {
	ID                 primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	Name               string             `json:"name" bson:"name"`
	Description        string             `json:"description" bson:"description"`
	IsActive           bool               `json:"is_active" bson:"isActive"`
	StrategyID         string             `json:"strategy_id" bson:"strategyId"`
	Type               string             `json:"type" bson:"type"`
	Platform           string             `json:"platform" bson:"platform"`
	StrategyType       string             `json:"strategy_type" bson:"strategyType"`
	PermissionActionId string             `json:"permission_action_id" bson:"permissionActionId"`
	CreatedAt          *time.Time         `json:"created_at" bson:"createdAt"`
	UpdatedAt          *time.Time         `json:"updated_at" bson:"updatedAt"`
	ActionTarget       string             `json:"action_target" bson:"actionTarget"`
}

type StrategyUser struct {
	ID                    primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	StrategyID            string             `json:"strategy_id" bson:"strategyId"`
	UserID                string             `json:"user_id" bson:"userId"`
	WalletAddress         string             `json:"wallet_address" bson:"walletAddress"`
	CoinbaseWalletAddress string             `json:"coinbase_wallet_address" bson:"coinbaseWalletAddress"`
	Status                string             `json:"status" bson:"status"`
	OrchestratorAddress   string             `json:"orchestrator_address" bson:"orchestratorAddress"`
	CreatedAt             *time.Time         `json:"created_at" bson:"createdAt"`
	UpdatedAt             *time.Time         `json:"updated_at" bson:"updatedAt"`
	TokenIds              []int              `json:"token_ids" bson:"tokenIds"`
}

type StrategyAction struct {
	ID              primitive.ObjectID     `json:"_id" bson:"_id,omitempty"`
	WalletAddress   string                 `json:"wallet_address" bson:"walletAddress"`
	StrategyAddress string                 `json:"strategy_address" bson:"strategyAddress"`
	Account         string                 `json:"account" bson:"account"`
	StrategyID      string                 `json:"strategy_id" bson:"strategyId"`
	StepID          string                 `json:"step_id" bson:"stepId"`
	Action          string                 `json:"action" bson:"action"`
	Title           string                 `json:"title" bson:"title"`
	Data            map[string]interface{} `json:"data" bson:"data"`
	CreatedAt       *time.Time             `json:"created_at" bson:"createdAt"`
	UpdatedAt       *time.Time             `json:"updated_at" bson:"updatedAt"`
	Status          string                 `json:"status" bson:"status"`
	ErrLog          string                 `json:"err_log" bson:"errLog"`
	TxHash          string                 `json:"tx_hash" bson:"txHash"`
	SupperTxHash    string                 `json:"supper_tx_hash" bson:"supperTxHash"`
	IsDefiAgent     bool                   `json:"is_defi_agent" bson:"isDefiAgent"`
	JobId           string                 `json:"job_id" bson:"jobId"`
	IsWorkerAction  bool                   `json:"is_worker_action" bson:"isWorkerAction"`
	Key             string                 `json:"key" bson:"key"`
	Protocol        string                 `json:"protocol" bson:"protocol"`
	Assets          []AssetList            `json:"assets" bson:"assets"`
	TransactionID   string                 `json:"transaction_id" bson:"transactionId"`
	Description     string                 `json:"description" bson:"description"`
	ChainId         int                    `json:"chain_id" bson:"chainId"`
}
type AssetList struct {
	AssetAddress string `json:"asset_address" bson:"assetAddress"`
	Amount       string `json:"amount" bson:"amount"`
}
type Pool struct {
	ID               primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	Name             string             `json:"name" bson:"name"`
	Address          string             `json:"address" bson:"address"`
	Protocol         string             `json:"protocol" bson:"protocol"`
	Status           string             `json:"status" bson:"status"`
	ChainId          int                `json:"chain_id" bson:"chainId"`
	DepositToken     string             `json:"deposit_token" bson:"depositToken"`
	DepositTokenName string             `json:"deposit_token_name" bson:"depositTokenName"`
	IsSnapshot       bool               `json:"is_snapshot" bson:"isSnapshot"`
}

type Protocol struct {
	ID        primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	Name      string             `json:"name" bson:"name"`
	Link      string             `json:"link" bson:"link"`
	CreatedAt *time.Time         `json:"created_at" bson:"createdAt"`
	UpdatedAt *time.Time         `json:"updated_at" bson:"updatedAt"`
	Logo      string             `json:"logo" bson:"logo"`
	Protocol  string             `json:"protocol" bson:"protocol"`
}

type Asset struct {
	ID           primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	Name         string             `json:"name" bson:"name"`
	TokenAddress string             `json:"token_address" bson:"tokenAddress"`
}

// //////////
type EventLog struct {
	ID        primitive.ObjectID     `json:"_id" bson:"_id,omitempty"`
	EventName string                 `json:"event_name" bson:"eventName"`
	EventData map[string]interface{} `json:"event_data" bson:"eventData"`
	CreatedAt time.Time              `json:"created_at" bson:"createdAt"`
	UpdatedAt time.Time              `json:"updated_at" bson:"updatedAt"`
}

//

type AgentStats struct {
	ID                 primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	WalletAddress      string             `json:"wallet_address" bson:"walletAddress"`
	StrategyId         string             `json:"strategy_id" bson:"strategyId"`
	Yield              float64            `json:"yield" bson:"yield"`
	Chains             []string           `json:"chains" bson:"chains"`
	CurrentPoolAmount  float64            `json:"current_pool_amount" bson:"currentPoolAmount"`
	Protocols          []string           `json:"protocols" bson:"protocols"`
	StrategyName       string             `json:"strategy_name" bson:"strategyName"`
	TotalSupplyAmmount float64            `json:"total_supply_ammount" bson:"totalSupplyAmmount"`
	WithdrawAmount     float64            `json:"withdraw_amount" bson:"withdrawAmount"`
	Status             string             `json:"status" bson:"status"`
}
type PermisionAction struct {
	ID           primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	ActionTarget string             `json:"action_target" bson:"actionTarget"`
}
type PoolAmount struct {
	Amount0 string
	Amount1 string
}
type LPProtocol struct {
	ID                 primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	Name               string             `json:"name" bson:"name"`
	Protocol           string             `json:"protocol" bson:"protocol"`
	StrategyId         string             `json:"strategy_id" bson:"strategyId"`
	WalletAddress      string             `json:"wallet_address" bson:"walletAddress"`
	AccountAddress     string             `json:"account_address" bson:"accountAddress"`
	PoolAddress        string             `json:"pool_address" bson:"poolAddress"`
	PositionNFTAddress string             `json:"position_nft_address" bson:"positionNFTAddress"`
	Status             string             `json:"status" bson:"status"`
	TokenIds           []string           `json:"token_ids" bson:"tokenIds"`
	CreatedAt          *time.Time         `json:"created_at" bson:"createdAt"`
	UpdatedAt          *time.Time         `json:"updated_at" bson:"updatedAt"`
}

/*
user_permissions

	{
	    "_id" : ObjectId("69296b8d4e87eb0b41de0eb7"),
	    "strategyId" : "6927b98bdbca49d144362f22",
	    "walletAddress" : "0x369847d9d3cd91d1ec5722a330ea32b325da37b6",
	    "status" : "active",
	    "orchestratorAddress" : "0x046f86f5da06fdf5dc3a83c953b1ee65b15e67a9",
	    "actionTargetSelector" : "",
	    "actionTarget" : "0xc1256ae5ff1cf2719d4937adb3bbccab2e00a2ca",
	    "sessionDetail" : null,
	    "permissionId" : "6927cf45dbca49d144362f86",
	    "usedCount" : NumberInt(22),
	    "isEnable" : true,
	    "__v" : NumberInt(0),
	    "createdAt" : ISODate("2025-11-28T09:29:49.149+0000"),
	    "updatedAt" : ISODate("2025-12-06T21:58:45.217+0000")
	}
*/
type UserPermission struct {
	ID                   primitive.ObjectID `json:"_id" bson:"_id,omitempty"`
	StrategyId           string             `json:"strategy_id" bson:"strategyId"`
	WalletAddress        string             `json:"wallet_address" bson:"walletAddress"`
	Status               string             `json:"status" bson:"status"`
	OrchestratorAddress  string             `json:"orchestrator_address" bson:"orchestratorAddress"`
	ActionTargetSelector string             `json:"action_target_selector" bson:"actionTargetSelector"`
	ActionTarget         string             `json:"action_target" bson:"actionTarget"`
	SessionDetail        interface{}        `json:"session_detail" bson:"sessionDetail"`
	PermissionId         string             `json:"permission_id" bson:"permissionId"`
	UsedCount            int                `json:"used_count" bson:"usedCount"`
	IsEnable             bool               `json:"is_enable" bson:"isEnable"`
	CreatedAt            *time.Time         `json:"created_at" bson:"createdAt"`
	UpdatedAt            *time.Time         `json:"updated_at" bson:"updatedAt"`
}
