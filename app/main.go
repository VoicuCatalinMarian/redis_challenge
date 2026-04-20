package main

import (
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
)

func main() {
    // Parse argumentele primite:
	// ./your_program.sh --dir /tmp/redis-files --dbfilename dump.rdb
	args := os.Args

    for i := 1; i < len(args); i++ {

		switch args[i] {

		case "--dir":
			if i+1 < len(args) {
				Config.Dir = args[i+1]
				i++
			}

		case "--dbfilename":
			if i+1 < len(args) {
				Config.DBFilename = args[i+1]
				i++
			}
		}
	}

    // Tabela de hash folosita pentru utilizarea concurenta din mai multe goroutine
	var store sync.Map

    // Utilizatorul default
	defaultUser := &User{
		Name: "default",
		NoPass: true,
		Passwords: []string{},
	}

    // Pornesc server TCP pe portul standard Redis 6379
    listener, err := net.Listen("tcp", "0.0.0.0:6379")
    if err != nil {
        fmt.Println("Error listening:", err)
		os.Exit(1)
    }

    defer listener.Close()

	for {
        // Accept conexiuni noi in mod continuu
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Error accepting connection:", err)
			os.Exit(1)
		}

        // Pornesc goroutina pentru fiecare client, asta permite serverul sa proceseze mai multi clienti concurent
		go handleConnection(conn, &store, defaultUser)
	}
    
}

func handleConnection(conn net.Conn, store *sync.Map, currentUser *User) {
    defer conn.Close()

    // Starea de autentificare este locala pentru fiecare conexiune
    authenticated := currentUser.NoPass

    // Fiecare client are propria lui coada de tranzactii
    state := &TransactionState{
        inTransaction:  false,
        queue:          [][]string{},
        watchedKeys:    make(map[string]int64),
    }

    for {
        buffer := make([]byte, 1024)
        n, err := conn.Read(buffer)
        if err != nil { return }

        parts := strings.Split(string(buffer[:n]), "\r\n")
        if len(parts) < 3 { continue }
        
        command := strings.ToUpper(parts[2])

        // Logica de tranzactii, lista de comenzi excluse din coada
        exceptions := []string{"EXEC", "MULTI", "DISCARD", "WATCH", "UNWATCH"}
        if state.inTransaction && !slices.Contains(exceptions, command){
            aux := make([]string, len(parts))
            copy(aux, parts)

            state.queue = append(state.queue, aux)
            conn.Write([]byte("+QUEUED\r\n"))
            continue
        }

        // Logica de securitate, ACL
        if !authenticated && command != "AUTH" {
            conn.Write([]byte("-NOAUTH Authentication required.\r\n"))
            continue
        }

        // Folosim un handle diferit in functie de task
        switch command {
        case "PING", "ECHO", "SET", "GET":
            handleBaseCommands(command, parts, conn, store)
            
        case "AUTH", "ACL":
            ok := handleAuthCommands(command, parts, conn, currentUser)
            if command == "AUTH" && ok {
                authenticated = true
            }

        case "RPUSH", "LPUSH", "LPOP", "LLEN", "LRANGE", "BLPOP":
            handleListCommands(command, parts, conn, store)

		case "TYPE", "XADD", "XRANGE", "XREAD":
			handleStreamCommands(command, parts, conn, store)

        case "INCR", "MULTI", "EXEC", "DISCARD":
            handleTransactionCommands(command, parts, conn, store, state)

        case "WATCH", "UNWATCH":
            handleOptimisticLockingCommands(command, parts, conn, store, state)

        case "CONFIG", "KEYS":
            handleRDBPersistence(command, parts, conn)

        default:
            conn.Write([]byte("-ERR unknown command\r\n"))
        }
    }
}