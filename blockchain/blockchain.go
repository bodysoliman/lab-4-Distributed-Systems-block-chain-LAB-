package blockchain

import (
	"labrpc"
	"sync"
	"sync/atomic"
	"time"
)

type Blockchain struct {
	mu    sync.Mutex
	peers []*labrpc.ClientEnd
	me    int

	chain      []Block
	pending    *Block
	difficulty int
	dead       int32
}

func (bc *Blockchain) Kill() {
	atomic.StoreInt32(&bc.dead, 1)
}

func (bc *Blockchain) killed() bool {
	return atomic.LoadInt32(&bc.dead) == 1
}

func (bc *Blockchain) createGenesisBlock() {
	genesis := Block{
		Index:     0,
		Timestamp: 0,
		Data:      "Genesis Block",
		PrevHash:  "",
		Hash:      GENESIS_HASH,
		Nonce:     0,
	}
	bc.chain = []Block{genesis}
}

type CreateNewBlockArgs struct {
	BlockData string
}

type CreateNewBlockReply struct {
}

func (bc *Blockchain) CreateNewBlock(args *CreateNewBlockArgs, reply *CreateNewBlockReply) {
	bc.mu.Lock()
	last := bc.chain[len(bc.chain)-1]
	difficulty := bc.difficulty
	bc.mu.Unlock()

	blk := Block{
		Index:     last.Index + 1,
		Timestamp: time.Now().UnixNano(),
		Data:      args.BlockData,
		PrevHash:  last.Hash,
	}
	mineBlock(&blk, difficulty)

	bc.mu.Lock()
	bc.pending = &blk
	bc.mu.Unlock()
}

type DownloadBlockchainArgs struct {
	From int
}

type DownloadBlockchainReply struct {
	Chain []Block
}

func (bc *Blockchain) DownloadBlockchain(args *DownloadBlockchainArgs, reply *DownloadBlockchainReply) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	reply.Chain = make([]Block, len(bc.chain))
	copy(reply.Chain, bc.chain)
}

func betterChain(a, b []Block) bool {
	if len(a) != len(b) {
		return len(a) > len(b)
	}
	return earlier(a[len(a)-1], b[len(b)-1])
}

func (bc *Blockchain) DownloadBlockchainFromPeers() {
	var wg sync.WaitGroup
	var rmu sync.Mutex
	var candidates [][]Block

	for i := range bc.peers {
		if i == bc.me {
			continue
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			args := DownloadBlockchainArgs{From: bc.me}
			var reply DownloadBlockchainReply
			if bc.peers[i].Call("Blockchain.DownloadBlockchain", &args, &reply) {
				rmu.Lock()
				candidates = append(candidates, reply.Chain)
				rmu.Unlock()
			}
		}(i)
	}
	wg.Wait()

	bc.mu.Lock()
	defer bc.mu.Unlock()

	best := bc.chain
	for _, c := range candidates {
		if !validChain(c, bc.difficulty) {
			continue
		}
		if betterChain(c, best) {
			best = c
		}
	}
	if len(best) > 0 && &best[0] != &bc.chain[0] {
		bc.chain = best
	}
	bc.dropStalePending()
}

func (bc *Blockchain) dropStalePending() {
	if bc.pending != nil && bc.pending.PrevHash != bc.chain[len(bc.chain)-1].Hash {
		bc.pending = nil
	}
}

func (bc *Blockchain) BroadcastNewBlock() {
	bc.mu.Lock()
	if bc.pending == nil {
		bc.mu.Unlock()
		return
	}
	blk := *bc.pending
	bc.mu.Unlock()

	// تأخير قصير يحاكي زمن انتشار الشبكة: يعطي فرصة لكل العقد المتنافسة
	// لتعدّن كتلها على نفس السلسلة قبل بدء الموافقات (مهم على الأجهزة ذات المعالج الواحد)
	time.Sleep(200 * time.Millisecond)

	var wg sync.WaitGroup
	var rmu sync.Mutex
	rejected := false

	for i := range bc.peers {
		if i == bc.me {
			continue
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			args := AddBlockArgs{Block: blk, From: bc.me}
			var reply AddBlockReply
			ok := bc.peers[i].Call("Blockchain.AddBlock", &args, &reply)
			if ok && !reply.Approved {
				rmu.Lock()
				rejected = true
				rmu.Unlock()
			}
		}(i)
	}
	wg.Wait()

	bc.mu.Lock()
	defer bc.mu.Unlock()

	if bc.pending == nil || bc.pending.Hash != blk.Hash {
		return
	}
	bc.pending = nil
	if rejected {
		return
	}
	last := bc.chain[len(bc.chain)-1]
	if last.Hash == blk.PrevHash {
		bc.chain = append(bc.chain, blk)
	}
}

type AddBlockArgs struct {
	Block Block
	From  int
}

type AddBlockReply struct {
	Approved bool
}

func (bc *Blockchain) AddBlock(args *AddBlockArgs, reply *AddBlockReply) {
	bc.mu.Lock()
	defer bc.mu.Unlock()

	reply.Approved = false
	blk := args.Block

	if !validBlock(blk, bc.difficulty) {
		return
	}

	last := bc.chain[len(bc.chain)-1]

	if blk.Index == last.Index+1 && blk.PrevHash == last.Hash {
		if bc.pending != nil && bc.pending.Index == blk.Index && earlier(*bc.pending, blk) {
			return
		}
		bc.chain = append(bc.chain, blk)
		bc.dropStalePending()
		reply.Approved = true
		return
	}

	if blk.Index == last.Index && blk.PrevHash == last.PrevHash {
		if blk.Hash == last.Hash {
			reply.Approved = true
			return
		}
		if earlier(blk, last) {
			bc.chain[len(bc.chain)-1] = blk
			bc.dropStalePending()
			reply.Approved = true
		}
		return
	}
}

func (bc *Blockchain) GetState() (int, string) {
	bc.mu.Lock()
	defer bc.mu.Unlock()
	return len(bc.chain), bc.chain[len(bc.chain)-1].Hash
}

func Make(peers []*labrpc.ClientEnd, me int, difficulty int, command chan string) *Blockchain {
	bc := &Blockchain{}
	bc.peers = peers
	bc.me = me
	bc.difficulty = difficulty

	bc.createGenesisBlock()

	go func() {
		for cmd := range command {
			if bc.killed() {
				return
			}
			switch cmd {
			case "Broadcast":
				bc.BroadcastNewBlock()
			case "DownloadBlockchain":
				bc.DownloadBlockchainFromPeers()
			}
			command <- "Done"
		}
	}()

	return bc
}
