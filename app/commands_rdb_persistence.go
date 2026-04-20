package main

import (
	"net"
	"strings"
)

func handleRDBPersistence(command string, parts []string, conn net.Conn) {
	switch command {
	case "CONFIG":

		if len(parts) < 7 {
			conn.Write([]byte("-ERR wrong number of arguments\r\n"))
			return
		}

		subcommand := strings.ToUpper(parts[4])

		switch subcommand {
		case "GET":
			param := strings.ToLower(parts[6])

			switch param {
			case "dir":
				response := "*2\r\n$3\r\ndir\r\n$" + stringLength(Config.Dir) + "\r\n" + Config.Dir + "\r\n"
				conn.Write([]byte(response))
			
			case "dbfilename":
				response := "*2\r\n$10\r\ndbfilename\r\n$" + stringLength(Config.DBFilename) + "\r\n" + Config.DBFilename + "\r\n"
				conn.Write([]byte(response))

			default:
				conn.Write([]byte("*0\r\n"))
			}
		}
	
	case "KEYS":
		
	}
}