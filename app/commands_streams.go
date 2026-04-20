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

// Handler pentru comenzile TYPE, XADD, XRANGE si XREAD
func handleStreamCommands(command string, parts []string, conn net.Conn, store *sync.Map) {
	switch command {
	case "TYPE":
		// TYPE returneaza tipul de date al unei chei
		if len(parts[4]) > 4 {
			key := parts[4]
			value, ok := store.Load(key)
			if !ok {
				conn.Write([]byte("+none\r\n"))
				return
			}

			entry := value.(ValueWithExpiry)

			// Inainte de a returnat tipul verific daca cheia a expirat
			if !entry.ExpiresAt.IsZero() && time.Now().After(entry.ExpiresAt) {
				store.Delete(key)
				conn.Write([]byte("+none\r\n"))
				return
			}

			response := fmt.Sprintf("+%s\r\n", entry.Type)
			conn.Write([]byte(response))
		}
	
	case "XADD":
		// XADD adauga o intrare noua intr-un stream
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

		// fa mai lizibil partea astqa sa se urmareasca mai usor
		if autoFull {
			// Generarea complet automata, ms curente si secventa 0 sau last + 1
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
			// Generarea partiala, ms sunt date, secventa automata
			time := strings.Split(ID, "-")[0]
			ms, _ = strconv.ParseInt(time, 10, 64)

			// MS trebuie sa fie > 0-0 si > lastID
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

		// salvarea datelor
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

		// Stream-ul a primit o intrare noua, deci cheia a fost modificata.
		touchKey(key)

		// Daca exista clienti blocati, ii anunt ca au venit date noi
		StreamBlManager.Mu.Lock()
		waiters := StreamBlManager.Waiting[key]
		for _, ch := range waiters {
			select {
			case ch <- struct{}{}: 	// Trimit notificarea la canal
			default:				
			}
		}
		StreamBlManager.Waiting[key] = nil	// Resetez lista de asteptare pentru cheie
		StreamBlManager.Mu.Unlock()

		conn.Write([]byte(ToBulkString(ID)))

	case "XRANGE":
		// XRANGE returneaza elemente dintr-un interval de ID-uri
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
		// XREAD poate fi apelat simplu sau cu optiunea BLOCK
		option := strings.ToUpper(parts[4])
		switch option {
		case "STREAMS":
			// Calculez numarul de stream-uri cerute
			n := (len(parts) - 6) / 2
			var response []any

			for i := 0; i < n ; i += 2 {
				key := parts[6 + i]
				ID := parts[6 + i + n]

				value, ok := store.Load(key)
				if !ok {
					continue
				}

				entry := value.(ValueWithExpiry).Value.([]Stream)
				msStart, seqStart := parseStreamID(ID)

				// modifica sa nu mai folosesc any
				var result []any
				for _, e := range entry {
					ms, seq := parseStreamID(e.ID)

					// Verific conditia de filtrare, ID-ul curent trebuie sa fie > decat pragul
					if (ms > msStart || (ms == msStart && seq > seqStart)) {
						var field []any
						for k, v := range e.Field {
							field = append(field, k, v)
						}
						
						result = append(result, []any{e.ID, field})
					}
				}

				// Daca am gasit date pentru acest stream le adaug la raspunsul global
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
			// BLOCK este optiunea pentru citirea blocanta, clientul asteapta o perioada de timp (timeout)
			timeout := parts[6]
			key := parts[10]
			ID := parts[12]

			// Simbolul "$" inseamna ca se vor returna doar date primite de acum incolo
			if ID == "$" {
				value, ok := store.Load(key)
				//ID = 0-0
				if ok {
					entry := value.(ValueWithExpiry).Value.([]Stream)
					if len(entry) > 0 {
						ID = entry[len(entry)-1].ID // Setez pragul la ultimul id existent
					} else {
						ID = "0-0"
					}
				} else {
					ID = "0-0"
				}
			}

			var response []any
			var result []any

			// Definesc o functie helper pentru a reciti stream-ul
			read := func() []any {
				var res []any

				value, ok := store.Load(key)
				if !ok {
					return res
				}
					entry := value.(ValueWithExpiry).Value.([]Stream)

					msStart, seqStart := parseStreamID(ID)

					for _, e := range entry {
						ms, seq := parseStreamID(e.ID)

						if (ms > msStart || (ms == msStart && seq > seqStart)) {
							var field []any
							for k, v := range e.Field {
								field = append(field, k, v)
							}

							res = append(res, []any{e.ID, field})
						}
					}
					return res
			}

			// Verific daca exista deja date noi
			result = read()
			if len(result) > 0 {
				response = append(response, []any{key, result})
				conn.Write([]byte(ToArray(response)))
				return
			} 

			// Pregatesc parametrii pentru blocare
			timeoutSec, _ := strconv.Atoi(timeout)
			timeoutDuration := time.Duration(timeoutSec) * time.Millisecond
			ch := make(chan struct{}, 1)

			// Inregistrez clientul in managerul de blocare
			StreamBlManager.Mu.Lock()
			StreamBlManager.Waiting[key] = append(StreamBlManager.Waiting[key], ch)
			StreamBlManager.Mu.Unlock()

			// Verific daca au venit date noi in timpul inregistrarii clientului blocant
			result = read()
			if len(result) > 0 {
				// Daca au venit, scot clientul din asteptare si raspund
				StreamBlManager.Mu.Lock()
					waiters := StreamBlManager.Waiting[key]					
					for i, w := range waiters {
						if w == ch {
							StreamBlManager.Waiting[key] = append(waiters[:i], waiters[i+1:]...)
							break
						}
					}
					StreamBlManager.Mu.Unlock()
				response = append(response, []any{key, result})
				conn.Write([]byte(ToArray(response)))
				return
			}

			// Gestionarea timeout-ului
			if timeoutSec == 0 {
				// 0 inseamna asteptare infinita
				<- ch
			} else {
				select {
				case <-time.After(timeoutDuration): // A expirat timpul
					// Scot clientul din lista de asteptare pentru a evita memory leaks
					StreamBlManager.Mu.Lock()
					waiters := StreamBlManager.Waiting[key]					
					for i, w := range waiters {
						if w == ch {
							StreamBlManager.Waiting[key] = append(waiters[:i], waiters[i+1:]...)
							break
						}
					}
					StreamBlManager.Mu.Unlock()

					conn.Write(([]byte("*-1\r\n")))
					return
				default:
					<-ch
				}
			}

			// Dupa ce clietul a fost deblocat citesc datele finale
			for {
				result = read()
				if len(result) > 0 {
					break
				}
			}

			if len(result) > 0 {
				response = append(response, []any{key, result})
				conn.Write([]byte(ToArray(response)))
				return
			} 

			conn.Write(([]byte("*-1\r\n")))
		}
	}
}
