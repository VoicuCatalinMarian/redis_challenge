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
		option := parts[4]
		switch option {
		case "STREAMS":
			start := 6
			remaining := len(parts) - start

			// număr de perechi (key, id)
			n := remaining / 4

			var result []any

			for i := 0; i < n; i++ {
				key := parts[start + i*2]
				id := parts[start + (i+n)*2]

				value, ok := store.Load(key)
				if !ok {
					continue
				}

				stream := value.(ValueWithExpiry).Value.([]Stream)

				msStart, seqStart := parseStreamID(id)

				var entries []any

				for _, e := range stream {
					ms, seq := parseStreamID(e.ID)

					// STRICT mai mare
					if (ms > msStart) || (ms == msStart && seq > seqStart) {
						var fields []any
						for k, v := range e.Field {
							fields = append(fields, k, v)
						}

						entries = append(entries, []any{e.ID, fields})
					}
				}

				// doar dacă stream-ul are rezultate
				if len(entries) > 0 {
					result = append(result, []any{key, entries})
				}
			}

			// dacă niciun stream nu are rezultate → nil
			if len(result) == 0 {
				conn.Write([]byte("$-1\r\n"))
				return
			}

			conn.Write([]byte(ToArray(result)))
		case "BLOCK":

		}
	}
}
