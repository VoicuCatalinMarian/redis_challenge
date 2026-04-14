package main

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
	"math"
)

func handleStreamCommands(command string, parts []string, conn net.Conn, store *sync.Map) {
	switch command {
	case "TYPE":
		if len(parts[4]) > 4 {
			key := parts[4]
			value, ok := store.Load(key)
			if !ok {
				conn.Write([]byte("+none\r\n"))
				return
			}

			entry := value.(ValueWithExpiry)

			if !entry.ExpiresAt.IsZero() && time.Now().After(entry.ExpiresAt) {
				store.Delete(key)
				conn.Write([]byte("+none\r\n"))
				return
			}

			response := fmt.Sprintf("+%s\r\n", entry.Type)
			conn.Write([]byte(response))
		}
	
	case "XADD":
		if len(parts) < 8 {
			return
		}

		key := parts[4]
		ID := parts[6]

		var ms, seq int64
		autoSeq := strings.HasSuffix(ID, "-*")
		autoFull := ID == "*"

		var entry []Stream
		value, ok := store.Load(key)
		if ok {
			entry = value.(ValueWithExpiry).Value.([]Stream)
		}

		if autoFull {
			ms = time.Now().UnixMilli()
			seq = 0

			if len(entry) > 0 {
				lastEntry := entry[len(entry)-1]
				lastMs, lastSeq := parseStreamID(lastEntry.ID)

				if ms <= lastMs {
					ms = lastMs
					seq = lastSeq + 1
				}
			}
			
			ID = fmt.Sprintf("%d-%d", ms, seq)
		} else if autoSeq {
			time := strings.Split(ID, "-")[0]
			ms, _ = strconv.ParseInt(time, 10, 64)

			if len(entry) == 0 {
				if ms == 0 {
					seq = 1
				} else {
					seq = 0
				}
			} else {
				lastEntry := entry[len(entry)-1]
				lastMs, lastSeq := parseStreamID(lastEntry.ID)

				if ms == lastMs {
					seq = lastSeq + 1
				} else if ms > lastMs {
					seq = 0
				} else {
					conn.Write([]byte("-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"))
					return
				}
			}

			ID = fmt.Sprintf("%d-%d", ms, seq)
		} else {
			ms, seq = parseStreamID(ID)

			if ms == 0 && seq == 0 {
				conn.Write([]byte("-ERR The ID specified in XADD must be greater than 0-0\r\n"))
        		return
			}

			if len(entry) > 0 {
				lastEntry := entry[len(entry)-1]
				lastMs, lastSeq := parseStreamID(lastEntry.ID)

				if ms < lastMs || (ms == lastMs && seq <= lastSeq) {
					conn.Write([]byte("-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n"))
					return
				}
    		}
		}

		field := make(map[string]string)
		for i := 8; i < len(parts); i += 4 {
			if i+2 < len(parts) {
				field[parts[i]] = parts[i+2]
			}
		}

		entry = append(entry, Stream{
			ID: ID,
			Field: field,
		})

		store.Store(key, ValueWithExpiry{
			Value: entry,
			Type: "stream",
		})

		StreamBlManager.Mu.Lock()
		waiters := StreamBlManager.Waiting[key]
		for _, ch := range waiters {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
		StreamBlManager.Waiting[key] = nil
		StreamBlManager.Mu.Unlock()

		conn.Write([]byte(ToBulkString(ID)))

	case "XRANGE":
		key := parts[4]
		begin := parts[6]
		end := parts[8]

		value, ok := store.Load(key)
		if !ok {
			conn.Write([]byte(ToArray([]any{})))
			return
		}

		entry := value.(ValueWithExpiry).Value.([]Stream)

		var msBegin, seqBegin, msEnd, seqEnd int64

		if begin == "-" {
			msBegin = 0
			seqBegin = 0
		} else {
			msBegin, seqBegin = parseStreamID(begin)
		}

		if end == "+" {
			msEnd = math.MaxInt64
			seqEnd = math.MaxInt64
		} else {
			msEnd, seqEnd = parseStreamID(end)
		}

		var result []any
		for _, e := range entry {
			ms, seq := parseStreamID(e.ID)

			if (ms > msBegin || (ms == msBegin && seq >= seqBegin)) && (ms < msEnd || (ms == msEnd && seq <= seqEnd)) {
				var field []any
				for k, v := range e.Field {
					field = append(field, k, v)
				}

				result = append(result, []any{e.ID, field})
			}
		}
			
		conn.Write([]byte(ToArray(result)))


	case "XREAD":
		option := strings.ToUpper(parts[4])
		switch option {
		case "STREAMS":
			n := (len(parts) - 6) / 2

			var response []any

			for i := 0; i < n ; i += 2 {
				key := parts[6 + i]
				ID := parts[6 + i + n]

				value, ok := store.Load(key)
				if !ok {
					// conn.Write([]byte("$-1\r\n"))
					// return
					continue
				}

				entry := value.(ValueWithExpiry).Value.([]Stream)

				msStart, seqStart := parseStreamID(ID)

				var result []any

				for _, e := range entry {
					ms, seq := parseStreamID(e.ID)

					if (ms > msStart || (ms == msStart && seq > seqStart)) {
						var field []any
						for k, v := range e.Field {
							field = append(field, k, v)
						}

						result = append(result, []any{e.ID, field})
					}
				}

				if len(result) > 0 {
					response = append(response, []any{key, result})
				}
			}


			if len(response) == 0 {
				conn.Write([]byte("$-1\r\n"))
				return
			}

			conn.Write([]byte(ToArray(response)))
			
		case "BLOCK":
			// Verificăm dacă avem BLOCK
        isBlock := strings.ToUpper(parts[4]) == "BLOCK"
        
        var timeoutMs int
        var streamIdx int // Unde începe lista de chei în "parts"

        if isBlock {
            timeoutMs, _ = strconv.Atoi(parts[6])
            streamIdx = 10 // XREAD BLOCK 1000 STREAMS <key> <id>
        } else {
            streamIdx = 6  // XREAD STREAMS <key> <id>
        }

        // Calculăm câte stream-uri sunt (Redis permite mai multe: STREAMS k1 k2 id1 id2)
        numStreams := (len(parts) - streamIdx) / 2
        
        // Funcție helper pentru a citi datele noi
        readData := func(keys []string, ids []string) []any {
            var response []any
            for i := 0; i < numStreams; i++ {
                key := keys[i]
                lastReadID := ids[i]
                
                // Gestionăm ID-ul special "$"
                if lastReadID == "$" {
                    val, ok := store.Load(key)
                    if ok {
                        entries := val.(ValueWithExpiry).Value.([]Stream)
                        if len(entries) > 0 {
                            lastReadID = entries[len(entries)-1].ID
                        } else {
                            lastReadID = "0-0"
                        }
                    } else {
                        lastReadID = "0-0"
                    }
                }

                val, ok := store.Load(key)
                if !ok { continue }
                entries := val.(ValueWithExpiry).Value.([]Stream)
                msStart, seqStart := parseStreamID(lastReadID)

                var result []any
                for _, e := range entries {
                    ms, seq := parseStreamID(e.ID)
                    if ms > msStart || (ms == msStart && seq > seqStart) {
                        var fields []any
                        for k, v := range e.Field {
                            fields = append(fields, k, v)
                        }
                        result = append(result, []any{e.ID, fields})
                    }
                }
                if len(result) > 0 {
                    response = append(response, []any{key, result})
                }
            }
            return response
        }

        // keys := parts[streamIdx : streamIdx+numStreams*2 : 2] // Extragem doar cheile (din 2 în 2)
        // Atenție: Logica ta de indexare pentru ID-uri trebuie să fie precisă
        // IDs sunt la streamIdx + numStreams*2
        actualKeys := []string{}
        actualIDs := []string{}
        for i := 0; i < numStreams; i++ {
            actualKeys = append(actualKeys, parts[streamIdx + i*2])
            actualIDs = append(actualIDs, parts[streamIdx + numStreams*2 + i*2])
        }

        // 1. Încercăm citirea imediată
        finalResponse := readData(actualKeys, actualIDs)
        if len(finalResponse) > 0 {
            conn.Write([]byte(ToArray(finalResponse)))
            return
        }

        // 2. Dacă e sincronic și nu avem date, returnăm NULL
        if !isBlock {
            conn.Write([]byte("$-1\r\n"))
            return
        }

        // 3. Logica de blocare
        ch := make(chan struct{}, 1)
        StreamBlManager.Mu.Lock()
        for _, key := range actualKeys {
            StreamBlManager.Waiting[key] = append(StreamBlManager.Waiting[key], ch)
        }
        StreamBlManager.Mu.Unlock()

        // Cleanup function
        cleanup := func() {
            StreamBlManager.Mu.Lock()
            for _, key := range actualKeys {
                waiters := StreamBlManager.Waiting[key]
                for i, w := range waiters {
                    if w == ch {
                        StreamBlManager.Waiting[key] = append(waiters[:i], waiters[i+1:]...)
                        break
                    }
                }
            }
            StreamBlManager.Mu.Unlock()
        }

        // Așteptăm notificare sau timeout
        var waitChan <-chan time.Time
        if timeoutMs > 0 {
            waitChan = time.After(time.Duration(timeoutMs) * time.Millisecond)
        } else {
            // timeout 0 înseamnă așteptare infinită
            waitChan = make(chan time.Time) 
        }

        select {
        case <-ch:
            cleanup()
            // După notificare, citim din nou
            finalResponse = readData(actualKeys, actualIDs)
            if len(finalResponse) > 0 {
                conn.Write([]byte(ToArray(finalResponse)))
            } else {
                conn.Write([]byte("$-1\r\n"))
            }
        case <-waitChan:
            cleanup()
            conn.Write([]byte("$-1\r\n"))
        }
		}
	}
}
