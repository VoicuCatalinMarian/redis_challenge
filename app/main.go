package main

import (
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
)

func main() {

	var store sync.Map

	defaultUser := &User{
		Name: "default",
		NoPass: true,
		Passwords: []string{},
	}

    listener, err := net.Listen("tcp", "0.0.0.0:6379")
    if err != nil {
        fmt.Println("Error listening:", err)
		os.Exit(1)
    }

    defer listener.Close()

	for {
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Error accepting connection:", err)
			os.Exit(1)
		}

		go handleConnection(conn, &store, defaultUser)
	}
    
}

func handleConnection(conn net.Conn, store *sync.Map, currentUser *User) {
    defer conn.Close()
    authenticated := currentUser.NoPass

    state := &TransactionState{
        inTransaction:  false,
        queue:          [][]string{},
    }

    for {
        buffer := make([]byte, 1024)
        n, err := conn.Read(buffer)
        if err != nil { return }

        parts := strings.Split(string(buffer[:n]), "\r\n")
        if len(parts) < 3 { continue }
        
        command := strings.ToUpper(parts[2])

        // exceptions := []string{"EXEC", "MULTI", "DISCARD", "WATCH"}

        if state.inTransaction && 
            command != "EXEC" && 
            command != "MULTI" && 
            command != "DISCARD" && 
            command != "WATCH" {
            aux := make([]string, len(parts))
            copy(aux, parts)

            state.queue = append(state.queue, aux)
            conn.Write([]byte("+QUEUED\r\n"))
            continue
        }

        if !authenticated && command != "AUTH" {
            conn.Write([]byte("-NOAUTH Authentication required.\r\n"))
            continue
        }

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

        default:
            conn.Write([]byte("-ERR unknown command\r\n"))
        }
    }
}