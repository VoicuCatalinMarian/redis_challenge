package main

import (
	"net"
	"strconv"
	"sync"
	"time"
	"fmt"
)

func handleListCommands(command string, parts []string, conn net.Conn, store *sync.Map) {
	switch command {
	case "RPUSH", "LPUSH":
		key := parts[4]

		var newElements []string
		for i := 6; i < len(parts); i += 2 {
			if parts[i] != "" {
				newElements = append(newElements, parts[i])
			}
		}

		currentLen := 0
		if value, ok := store.Load(key); ok {
			currentLen = len(value.(ValueWithExpiry).Value.([]string))
		}
		newLen := currentLen + len(newElements)

		ListBlManager.Mu.Lock()

		waiters := ListBlManager.Waiting[key]
		for len(waiters) > 0 && len(newElements) > 0 {
			element := newElements[0]
			newElements = newElements[1:]

			ch := waiters[0]
			ListBlManager.Waiting[key] = waiters[1:]
			ch <-element
			waiters = ListBlManager.Waiting[key]
		}

		ListBlManager.Mu.Unlock()

		if len(newElements) > 0 {
			var list []string
			
			if value, ok := store.Load(key); ok {
				list = value.(ValueWithExpiry).Value.([]string)
			}

			if command == "RPUSH" {
				list = append(list, newElements...)
			} else { //LPUSH
				// de vazut cum pot sa fac sa nu fie asa costisitoarea impachetarea
				for _, element := range newElements {
					list = append([]string{element}, list...)
				}
			}

			store.Store(key, ValueWithExpiry{Value: list, Type: "list"})

			// Lista a fost modificata, deci crestem versiunea cheii.
			touchKey(key)
		}

		conn.Write([]byte(ToInteger(newLen)))

	case "LRANGE":
		if len(parts) > 8 {
			key := parts[4]
			begin, _ := strconv.Atoi(parts[6])
			end, _ := strconv.Atoi(parts[8])

			entry, ok := store.Load(key)
			if !ok {
				conn.Write([]byte(ToArray([]any{})))
				return
			}

			list := entry.(ValueWithExpiry).Value.([]string)
			n := len(list)

			if begin < 0 { begin = n + begin }
			if begin < 0 { begin = 0 }
			if end < 0 { end = n + end }
			if end >= n { end = n - 1 }

			if begin >= n || begin > end {
				conn.Write([]byte(ToArray([]any{})))
			} else {
				conn.Write([]byte(ToArray(list[begin : end+1])))
			}
		}

	case "LLEN":
		key := parts[4]

		if value, ok := store.Load(key); ok {
			list := value.(ValueWithExpiry).Value.([]string)
			conn.Write([]byte(ToInteger(len(list))))
		} else {
			conn.Write([]byte(ToInteger(0)))
		}

	case "LPOP":
		key := parts[4]

		count := 1
		hasCount := false

		if len(parts) > 6 {
			if n, err := strconv.Atoi(parts[6]); err == nil {
				count = n
				hasCount = true
			} else {
				fmt.Println("Error in pop length converting: %w", err)
				return
			}
		}

		value, ok := store.Load(key)
		if !ok {
			conn.Write([]byte("$-1\r\n"))
			return
		}
		
		list := value.(ValueWithExpiry).Value.([]string)

		if count > len(list) { count = len(list) }
		
		results := list[:count]
		store.Store(key, ValueWithExpiry{Value: list[count:], Type: "list"})

		// LPOP modifica structura listei, deci cheia trebuie marcata ca atinsa
		touchKey(key)

		if !hasCount {
			conn.Write([]byte(ToBulkString(results[0])))
		} else {
			conn.Write([]byte(ToArray(results)))
		}

	case "BLPOP":
		key := parts[4]
		timeoutSec, _ := strconv.ParseFloat(parts[6], 64)
		timeoutDuration := time.Duration(timeoutSec * float64(time.Second))

		if value, ok := store.Load(key); ok {
			list := value.(ValueWithExpiry).Value.([]string)

			if len(list) > 0 {
				element := list[0]
				store.Store(key, ValueWithExpiry{Value: list[1:], Type: "list"})

				// BLPOP modifica structura listei, deci cheia trebuie marcata ca atinsa
				touchKey(key)

				conn.Write([]byte(ToArray([]any{key, element})))
				return
			}
		}

		ch := make(chan string)

		ListBlManager.Mu.Lock()
		ListBlManager.Waiting[key] = append(ListBlManager.Waiting[key], ch)
		ListBlManager.Mu.Unlock()

		if timeoutSec == 0 {
			element := <-ch
			conn.Write([]byte(ToArray([]any{key, element})))
		} else {
			select {
			case element := <-ch:
				conn.Write([]byte(ToArray([]any{key, element})))
			case <-time.After(timeoutDuration):
				ListBlManager.Mu.Lock()
				
				waiters := ListBlManager.Waiting[key]
				for i, w := range waiters {
					if w == ch {
						ListBlManager.Waiting[key] = append(waiters[:i], waiters[i+1:]...)
						break
					}
				}

				ListBlManager.Mu.Unlock()

				conn.Write([]byte("*-1\r\n"))
			}
		}
	}
}