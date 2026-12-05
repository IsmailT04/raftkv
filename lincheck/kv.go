package lincheck

import "fmt"

// KVInput is one key-value operation, matching what raftkv's store offers.
type KVInput struct {
	Op       string // "get" | "put" | "delete" | "cas"
	Key      string
	Value    string  // put / cas: new value
	Expected *string // cas: nil means "key must not exist"
}

// KVOutput is what the client observed.
type KVOutput struct {
	Unknown bool   // timed out: the operation may or may not have happened
	OK      bool   // cas swapped / delete found the key
	Found   bool   // get: key exists
	Value   string // get: the value read
}

// KVState is the value of a single key (histories are partitioned by key).
type KVState struct {
	Value  string
	Exists bool
}

// KVModel is a sequential key-value store with linearizable get, put,
// delete and compare-and-swap.
var KVModel = Model[KVState, KVInput, KVOutput]{
	Init: func() KVState { return KVState{} },
	Step: func(s KVState, in KVInput, out KVOutput) (bool, KVState) {
		switch in.Op {
		case "get":
			if out.Unknown {
				return true, s
			}
			return out.Found == s.Exists && (!s.Exists || out.Value == s.Value), s
		case "put":
			return true, KVState{Value: in.Value, Exists: true}
		case "delete":
			return out.Unknown || out.OK == s.Exists, KVState{}
		case "cas":
			match := (in.Expected == nil && !s.Exists) || (in.Expected != nil && s.Exists && *in.Expected == s.Value)
			if !out.Unknown && out.OK != match {
				return false, s
			}
			if match {
				return true, KVState{Value: in.Value, Exists: true}
			}
			return true, s
		}
		return false, s
	},
	Partition: func(h []Operation[KVInput, KVOutput]) [][]Operation[KVInput, KVOutput] {
		byKey := map[string][]Operation[KVInput, KVOutput]{}
		var keys []string
		for _, op := range h {
			if _, ok := byKey[op.Input.Key]; !ok {
				keys = append(keys, op.Input.Key)
			}
			byKey[op.Input.Key] = append(byKey[op.Input.Key], op)
		}
		out := make([][]Operation[KVInput, KVOutput], 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Describe: func(op Operation[KVInput, KVOutput]) string {
		in, out := op.Input, op.Output
		var call string
		switch in.Op {
		case "get", "delete":
			call = fmt.Sprintf("%s(%s)", in.Op, in.Key)
		case "put":
			call = fmt.Sprintf("put(%s, %q)", in.Key, in.Value)
		case "cas":
			exp := "∅"
			if in.Expected != nil {
				exp = fmt.Sprintf("%q", *in.Expected)
			}
			call = fmt.Sprintf("cas(%s, %s → %q)", in.Key, exp, in.Value)
		}
		var res string
		switch {
		case out.Unknown:
			res = "unknown"
		case in.Op == "get" && !out.Found:
			res = "not found"
		case in.Op == "get":
			res = fmt.Sprintf("%q", out.Value)
		default:
			res = fmt.Sprintf("ok=%v", out.OK)
		}
		ret := "∞"
		if op.Return != Unknown {
			ret = fmt.Sprint(op.Return)
		}
		return fmt.Sprintf("client %d [%d, %s] %s -> %s", op.ClientID, op.Call, ret, call, res)
	},
}
