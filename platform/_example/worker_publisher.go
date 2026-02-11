package main

import (
	"fmt"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	worker "github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/service/worker/event"
)

type Worker struct {
	worker.Worker
}

type EventDataTest struct {
	Wid   string `json:"wid"`
	Chain string `json:"chain"`
	Cid   string `json:"cid"`
	Uid   string `json:"uid"`
}

var Wids = []string{
	"0x0000000000004946c0e9f43f4dee607b0ef1fa1c",
	"0x000000000000d0151e748d25b766e77efe2a6c83",
	"0x0000000000085d4780b73119b644ae5ecd22b376",
	"0x0000000000095413afc295d19edeb1ad7b71c952",
	"0x0000000000b3f879cb30fe243b4dfee438691c04",
	"0x0000000005c6b7c1fd10915a05f034f90d524d6e",
	"0x00000000441378008ea67f4284a57932b1c000a5",
	"0x000000007a58f5f58e697e51ab0357bc9e260a04",
	"0x00000000000045166c45af0fc6e4cf31d9e14b9a",
	"0x0000000000004946c0e9f43f4dee607b0ef1fa1c",
}

var Chains = []string{
	"eth",
	"bsc",
	"avax",
}

var Cids = []string{
	"0x95222290dd7278aa3ddd389cc1e1d165cc4bafe5",
	"0x4675C7e5BaAFBFFbca748158bEcBA61ef3b0a263",
	"0xa9d1e08c7793af67e9d92fe308d5697fb81d3e43",
	"0x0000000000095413afc295d19edeb1ad7b71c952",
	"0x0000000000b3f879cb30fe243b4dfee438691c04",
	"0x0000000005c6b7c1fd10915a05f034f90d524d6e",
	"0x00000000441378008ea67f4284a57932b1c000a5",
	"0x000000007a58f5f58e697e51ab0357bc9e260a04",
	"0x00000000000045166c45af0fc6e4cf31d9e14b9a",
	"0x0000000000004946c0e9f43f4dee607b0ef1fa1c",
}

var Uids = []string{
	"0x95222290dd7278aa3ddd389cc1e1d165cc4bafe5",
	"0x4675C7e5BaAFBFFbca748158bEcBA61ef3b0a263",
	"0xa9d1e08c7793af67e9d92fe308d5697fb81d3e43",
	"0x0000000000095413afc295d19edeb1ad7b71c952",
	"0x0000000000b3f879cb30fe243b4dfee438691c04",
	"0x0000000005c6b7c1fd10915a05f034f90d524d6e",
	"0x00000000441378008ea67f4284a57932b1c000a5",
	"0x000000007a58f5f58e697e51ab0357bc9e260a04",
	"0x00000000000045166c45af0fc6e4cf31d9e14b9a",
	"0x0000000000004946c0e9f43f4dee607b0ef1fa1c",
}

func main() {
	var w Worker
	w.Initial("demo", nil, nil)

	for i := 0; i < len(Wids); i++ {
		for _, chain := range Chains {
			event := event.Event{
				EventName: "test_event",
				EventData: map[string]interface{}{
					"wid":   Wids[i],
					"cid":   Cids[i],
					"uid":   Uids[i],
					"chain": chain,
				},
				Uid: fmt.Sprintf("%s_%s_%s_%s", Wids[i], Cids[i], Uids[i], chain),
			}
			w.PushEvent(event)
		}
	}

}
