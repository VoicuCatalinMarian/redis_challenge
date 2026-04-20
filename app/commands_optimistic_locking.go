package main

import (
	"net"
	"sync"
)

func handleOptimisticLockingCommands(command string, parts []string, conn net.Conn, store *sync.Map, state *TransactionState) {
	switch command{
	case "WATCH":
		// WATCH nu este permis dupa intrarea in MULTI
		if state.inTransaction {
			conn.Write([]byte("-ERR WATCH inside MULTI is not allowed\r\n"))
			return
		}

		// WATCH poate primi una sau mai multe chei
		for i := 4; i < len(parts); i += 2 {
            if parts[i] == "" {
                continue
            }

            key := parts[i]

            // Salvam versiunea cheii in momentul WATCH
            state.watchedKeys[key] = getKeyVersion(key)
        }

		conn.Write([]byte("+OK\r\n"))

	case "UNWATCH":
		// Stergem toate cheile urmarite pentru conexiunea curenta.
        clearWatchState(state)
        conn.Write([]byte("+OK\r\n"))
	}
}