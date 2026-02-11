package pulsar

import (
	"context"
	"encoding/hex"
	"errors"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/apm/apmelk"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/utils"
	"go.elastic.co/apm/v2"
	//"fmt"
)

func GenerateAPMTxnContext(event event.Event, TxnName string) (*apmelk.APMTransaction, context.Context, error) {
	ctx := context.Background()
	if !apmelk.GetGlobalEnableAPM() {
		return nil, ctx, nil
	}
	event_header := event.EventHeader
	var apm_trace_context apm.TraceContext
	if event_header != nil {
		header, _ := utils.ItoDictionary(event_header)
		if header["apm_trace_context"] != nil {
			d, err := utils.ItoDictionary(header["apm_trace_context"])
			if err != nil {
				return nil, ctx, err
			}
			//get traceid
			if d["Trace"] == nil {
				return nil, ctx, errors.New("TraceID is empty")
			}
			trace_data, err := hex.DecodeString(utils.ItoString(d["Trace"]))
			if err != nil {
				return nil, ctx, err
			}
			apm_trace_context.Trace = apmelk.GetTraceIDFromBytes(trace_data)

			//get spanid
			if d["Span"] == nil {
				return nil, ctx, errors.New("SpanID is empty")
			}
			span_data, err := hex.DecodeString(utils.ItoString(d["Span"]))
			if err != nil {
				return nil, ctx, err
			}
			apm_trace_context.Span = apmelk.GetSpanIDFromBytes(span_data)

			//get options
			if d["Options"] == nil {
				return nil, ctx, errors.New("APM Transaction Option is empty")
			}
			option := uint8(utils.ItoInt(d["Options"]))
			apm_trace_context.Options = apmelk.GetTraceOptionsUInt8(option)
		}
	}

	t, ctx := apmelk.NewTransaction(ctx, TxnName, "", event, event.Uid, apm_trace_context)
	//fmt.Printf("apm trace context: %+v\r\n",apm_trace_context)
	//
	//new txn
	/*opts := apmelk.TransactionOptions{}
	opts = apmelk.TransactionOptions{
		TraceContext: apm_trace_context,
	}
	t := apmelk.DefaultTracer().StartTransactionOptions(TxnName, "",opts)
	t.TransactionData.Context.SetCustom("data",event)
	c := apm.ContextWithTransaction(ctx, t)
	*/
	return t, ctx, nil
}
