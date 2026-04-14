package main

import (
    "fmt"
    "strings"
    "strconv"
    "sync"
)

// Formeaza un string in formatul RESP Bulk String
func ToBulkString(s string) string {
    return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s)
}

// Formateaza un numar intreg in formatul RESP Integer
func ToInteger(n int) string {
    return fmt.Sprintf(":%d\r\n", n)
}

// Functie recursiva care transforma slice-uri GO in RESP Arrays
// Folosita in comenzi precum LRANGE, XREAD, EXEC...
func ToArray(input any) string {
    var elements []any

    // Input normalizat intr-un slice de interfete pentru a putea fi parcurs unitar
    switch v := input.(type) {
    case []any:
        elements = v
    case []string:
        elements = make([]any, len(v))
        for i, s := range v {
            elements[i] = s
        }
    default:
        elements = []any{v}
    }

    var sb strings.Builder
    sb.WriteString(fmt.Sprintf("*%d\r\n", len(elements)))
    
    // Iteram prin fiecare element si il formatez in functie de tipul lui
    for _, element := range elements {
        switch e := element.(type) {
        case string:
            sb.WriteString(ToBulkString(e))
        case int:
            sb.WriteString(fmt.Sprintf(":%d\r\n", e))
        case bool:
            if e { 
                sb.WriteString(":1\r\n")
            } else { 
                sb.WriteString(":0\r\n") 
            }
        case []string:
            // Daca avem un array in array, apelam functia din nou
            sb.WriteString(ToArray(e))
        case []any:   
            sb.WriteString(ToArray(e))
        default:
            sb.WriteString(ToBulkString(fmt.Sprint(e)))
        }
    }
    return sb.String()
}

// Desparte un ID de stream in componentele sale numerice, ms si numarul de secventa
func parseStreamID(id string) (int64, int64) {
    parts := strings.Split(id, "-")
    ms, _ := strconv.ParseInt(parts[0], 10, 64)
    seq, _ := strconv.ParseInt(parts[1], 10, 64)
    return ms, seq
}

// Folosit in timpul comenzii EXEC, este implementarea metodei io.Writer pentru structura MoclConn
// In loc sa trimita datele pe placa le stocheaza intr-un slice de bytes in memorie
func (m *MockConn) Write(b []byte) (int, error) {
    m.Buffer = append(m.Buffer, b...)
    return len(b), nil
}

// Un ruter folosit pentru comanda EXEC, apeleaza handler-ele comenzilor salvate in coada, trecandu-le MockConn
func executeQueue(command string, parts []string, mock *MockConn, store *sync.Map, state *TransactionState) {
    switch command {
        case "SET", "GET":
		handleBaseCommands(command, parts, mock, store)

    case "INCR":
		handleTransactionCommands(command, parts, mock, store, state)

    case "WATCH", "UNWATCH":
        handleOptimisticLockingCommands(command, parts, mock, store, state)
	}
}