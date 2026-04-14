package main

import (
	"net"
	"sync"
)

func handleOptimisticLockingCommands(command string, parts []string, conn net.Conn, store *sync.Map, state *TransactionState) {
	switch command{
	case "WATCH":
		

		conn.Write([]byte("+OK\r\n"))

	case "UNWATCH":
		
	}
}