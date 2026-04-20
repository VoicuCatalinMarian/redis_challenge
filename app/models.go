package main

import (
    "sync"
    "time"
    "net"
)

// Structura de baza pentru elemente salvarea elementelor
type ValueWithExpiry struct {
    Value     any           
    Type      string
    ExpiresAt time.Time
}

// Structura ce defineste un utilizator in sistem
type User struct {
    Name      string
    NoPass    bool         
    Passwords []string      
}

// Structura ce gestioneaza clientii care sunt in asteptare pentru BLPOP
type ListBlockingManager struct {
    Mu      sync.Mutex                  
    Waiting map[string][]chan string    
}

// Instanta globala a managerului de liste
var ListBlManager = &ListBlockingManager{
    Waiting: make(map[string][]chan string),
}

// Structura ce gestioneaza clientii care sunt in asteptare pentru XREAD BLOCK
// Similar cu cel de liste, dar notificarea se face printr-un struct{} (doar semnal, fara date)
type StreamBlockingManager struct {
    Mu      sync.Mutex
    Waiting map[string][]chan struct{}
}

// Instanta globala a managerului de stream-uri
var StreamBlManager = &StreamBlockingManager{
    Waiting: make(map[string][]chan struct{}),
}

// Structura ce reprezinta intrarea dintr-un stream
type Stream struct {
    ID      string
    Field   map[string]string
}

// Structura ce gestioneaza starea tranzactiei specifica fiecarui client
type TransactionState struct {
    inTransaction   bool
    queue           [][]string
    watchedKeys     map[string]int64
}

// Structura ce reprezinta un wrapper peste nett.Conn ce face ca serverul sa scrie in memorie
type MockConn struct {
    net.Conn
    Buffer      []byte
}

// Structura ce gestioneaza versiunea cheilor
type KeyVersionManager struct {
    Mu       sync.Mutex
    Versions map[string]int64
}

// Instanta globala folosita de tot serverul
var KeyVersions = &KeyVersionManager{
    Versions: make(map[string]int64),
}

// Configuratie server Redis (pentru RDB persistence)
type ServerConfig struct {
	Dir        string
	DBFilename string
}

// Configuratie globala a serverului
var Config = &ServerConfig{
	Dir:        "",
	DBFilename: "",
}