package main

import (
	"crypto/sha256"
	"fmt"
	"net"
	"strings"
)

func handleAuthCommands(command string, parts []string, conn net.Conn, currentUser *User) bool {
	switch command {
	case "AUTH":
		password := parts[6]
		hash := sha256.Sum256([]byte(password))
		hashStr := fmt.Sprintf("%x", hash)

		for _, pass := range currentUser.Passwords {
			if pass == hashStr {
				conn.Write([]byte("+OK\r\n"))
				return true
			}
		}

		conn.Write([]byte("-WRONGPASS invalid password\r\n"))
		return false

	case "ACL":
		option := strings.ToUpper(parts[4])
		switch option {
		case "WHOAMI":
			conn.Write([]byte(ToBulkString(currentUser.Name)))
		case "GETUSER":
			var flags []string

			if currentUser.NoPass { 
				flags = append(flags, "nopass") 
			}

			conn.Write([]byte(ToArray([]any{"flags", flags, "passwords", currentUser.Passwords})))
		case "SETUSER":
			for i := 6; i < len(parts); i += 2 {
				if strings.HasPrefix(parts[i], ">") {
					password := parts[i][1:]
					hash := sha256.Sum256([]byte(password))

					currentUser.Passwords = append(currentUser.Passwords, fmt.Sprintf("%x", hash))
					currentUser.NoPass = false
				}
			}
			
			conn.Write([]byte("+OK\r\n"))
		}
	}
	return false
}