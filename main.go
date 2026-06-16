package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin:     func(r *http.Request) bool { return true },
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
}

type User struct {
	ID       string `json:"id"`
	Username string `json:"username"`
}

type Message struct {
	Type    string `json:"type"`
	From    string `json:"from,omitempty"`
	To      string `json:"to,omitempty"`
	Content string `json:"content"`
	Name    string `json:"name,omitempty"`
	Time    string `json:"time,omitempty"`
}

type Client struct {
	conn *websocket.Conn
	user *User
	send chan Message
}

var (
	clients        = make(map[*Client]bool)
	users          = make(map[string]*User)
	broadcast      = make(chan Message)
	privateMsgs    = make(chan Message)
	register       = make(chan *Client)
	unregister     = make(chan *Client)
	mu             sync.RWMutex
	generalHistory = make([]Message, 0, 200)
	privateHistory = make(map[string][]Message)
	historyMu      sync.RWMutex
)

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	go handleClients()

	http.Handle("/static/", http.StripPrefix("/static/", http.FileServer(http.Dir("./static"))))
	http.HandleFunc("/", homePage)
	http.HandleFunc("/ws", wsHandler)
	http.HandleFunc("/api/users", getUsers)
	http.HandleFunc("/health", healthCheck)

	log.Printf("🐱 Pushistiks Team запущен на http://localhost:%s", port)

	if err := http.ListenAndServe("0.0.0.0:"+port, nil); err != nil {
		log.Fatal(err)
	}
}

func healthCheck(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

func getUsers(w http.ResponseWriter, r *http.Request) {
	mu.RLock()
	list := make([]*User, 0, len(users))
	for _, u := range users {
		list = append(list, u)
	}
	mu.RUnlock()
	json.NewEncoder(w).Encode(list)
}

func isMobile(r *http.Request) bool {
	ua := strings.ToLower(r.UserAgent())
	mobileKeywords := []string{"mobile", "android", "iphone", "ipad", "phone", "webos", "blackberry"}
	for _, keyword := range mobileKeywords {
		if strings.Contains(ua, keyword) {
			return true
		}
	}
	return false
}

func homePage(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")

	cssFile := "/static/desktop.css"
	if isMobile(r) {
		cssFile = "/static/mobile.css"
	}

	fmt.Fprint(w, getHTML(cssFile))
}

func wsHandler(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Print(err)
		return
	}

	client := &Client{
		conn: conn,
		user: &User{ID: fmt.Sprintf("%d", time.Now().UnixNano())},
		send: make(chan Message, 256),
	}

	register <- client
	go client.writePump()
	go client.readPump()
}

func handleClients() {
	for {
		select {
		case client := <-register:
			mu.Lock()
			clients[client] = true
			mu.Unlock()

			historyMu.RLock()
			for _, msg := range generalHistory {
				select {
				case client.send <- msg:
				default:
				}
			}
			historyMu.RUnlock()

		case client := <-unregister:
			mu.Lock()
			if _, ok := clients[client]; ok {
				delete(clients, client)
				delete(users, client.user.ID)
				close(client.send)
			}
			mu.Unlock()
			broadcastUsers()

		case msg := <-broadcast:
			historyMu.Lock()
			generalHistory = append(generalHistory, msg)
			if len(generalHistory) > 200 {
				generalHistory = generalHistory[1:]
			}
			historyMu.Unlock()

			mu.RLock()
			for c := range clients {
				select {
				case c.send <- msg:
				default:
				}
			}
			mu.RUnlock()

		case msg := <-privateMsgs:
			chatId := msg.From
			if msg.To != "" {
				chatId = msg.From + "_" + msg.To
			}
			historyMu.Lock()
			if privateHistory[chatId] == nil {
				privateHistory[chatId] = make([]Message, 0, 200)
			}
			privateHistory[chatId] = append(privateHistory[chatId], msg)
			if len(privateHistory[chatId]) > 200 {
				privateHistory[chatId] = privateHistory[chatId][1:]
			}
			historyMu.Unlock()

			mu.RLock()
			for c := range clients {
				if c.user.ID == msg.To || c.user.ID == msg.From {
					select {
					case c.send <- msg:
					default:
					}
				}
			}
			mu.RUnlock()
		}
	}
}

func broadcastUsers() {
	mu.RLock()
	list := make([]*User, 0, len(users))
	for _, u := range users {
		list = append(list, u)
	}
	mu.RUnlock()
	data, _ := json.Marshal(list)
	msg := Message{Type: "users", Content: string(data)}
	mu.RLock()
	for c := range clients {
		select {
		case c.send <- msg:
		default:
		}
	}
	mu.RUnlock()
}

func (c *Client) readPump() {
	defer func() {
		unregister <- c
		c.conn.Close()
	}()

	for {
		var msg Message
		err := c.conn.ReadJSON(&msg)
		if err != nil {
			break
		}

		switch msg.Type {
		case "join":
			c.user.Username = msg.Content
			if c.user.Username == "" {
				c.user.Username = "Пушистик"
			}
			mu.Lock()
			users[c.user.ID] = c.user
			mu.Unlock()

			c.send <- Message{Type: "userid", Content: c.user.ID}

			broadcast <- Message{
				Type:    "system",
				Content: fmt.Sprintf("🐱 %s присоединился", c.user.Username),
			}
			broadcastUsers()

		case "message":
			msg.From = c.user.ID
			msg.Name = c.user.Username
			msg.Time = time.Now().Format("15:04")
			broadcast <- msg

		case "private":
			msg.From = c.user.ID
			msg.Name = c.user.Username
			msg.Time = time.Now().Format("15:04")
			privateMsgs <- msg

		case "call":
			msg.From = c.user.ID
			msg.Name = c.user.Username
			msg.Time = time.Now().Format("15:04")
			mu.RLock()
			for client := range clients {
				if client.user.ID == msg.To {
					select {
					case client.send <- msg:
					default:
					}
					break
				}
			}
			mu.RUnlock()

		case "call_answer":
			msg.From = c.user.ID
			msg.Name = c.user.Username
			msg.Time = time.Now().Format("15:04")
			mu.RLock()
			for client := range clients {
				if client.user.ID == msg.To {
					select {
					case client.send <- msg:
					default:
					}
					break
				}
			}
			mu.RUnlock()

		case "call_end":
			msg.From = c.user.ID
			msg.Time = time.Now().Format("15:04")
			mu.RLock()
			for client := range clients {
				if client.user.ID == msg.To || client.user.ID == c.user.ID {
					select {
					case client.send <- msg:
					default:
					}
				}
			}
			mu.RUnlock()

		case "call_invite":
			msg.From = c.user.ID
			msg.Time = time.Now().Format("15:04")
			mu.RLock()
			for client := range clients {
				if client.user.ID == msg.To {
					select {
					case client.send <- msg:
					default:
					}
					break
				}
			}
			mu.RUnlock()

		case "webrtc_signal":
			msg.From = c.user.ID
			mu.RLock()
			for client := range clients {
				if client.user.ID == msg.To {
					select {
					case client.send <- msg:
					default:
					}
					break
				}
			}
			mu.RUnlock()
		}
	}
}

func (c *Client) writePump() {
	defer c.conn.Close()
	for msg := range c.send {
		if err := c.conn.WriteJSON(msg); err != nil {
			break
		}
	}
}

func getHTML(cssFile string) string {
	return `<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0, user-scalable=no, viewport-fit=cover">
    <title>🐱 Pushistiks Team</title>
    <link rel="stylesheet" href="` + cssFile + `">
    <link href="https://fonts.googleapis.com/css2?family=Quicksand:wght@400;500;600;700&display=swap" rel="stylesheet">
</head>
<body>
    <!-- Кнопка-котик для мобильных -->
    <button class="menu-toggle" onclick="toggleSidebar()">🐱</button>
    <div class="overlay" id="overlay" onclick="closeSidebar()"></div>
    
    <div class="app">
        <aside class="sidebar" id="sidebar">
            <div class="sidebar-header">
                <h1>🐱 Pushistiks Team</h1>
                <div class="subtitle">Пушистое общение</div>
            </div>
            <div class="user-info">
                <div class="user-avatar" id="userAvatar">😺</div>
                <div>
                    <div class="user-name" id="userName">...</div>
                    <div class="user-status">🟢 Онлайн</div>
                </div>
            </div>
            <nav class="nav">
                <button class="nav-btn active" onclick="switchChat('general')">
                    <span class="nav-icon">💬</span> Общий чат
                </button>
                <button class="nav-btn" onclick="switchChat('private')">
                    <span class="nav-icon">🔒</span> Личный чат
                </button>
            </nav>
            <div class="users-panel">
                <div class="users-header">
                    🐱 Онлайн <span class="users-count" id="usersCount">0</span>
                </div>
                <div id="onlineUsers" class="users-list"></div>
            </div>
        </aside>

        <main class="chat">
            <div class="chat-header">
                <div class="chat-title">
                    <span class="chat-icon">💬</span>
                    <h2 id="chatTitle">Общий чат</h2>
                </div>
                <div id="callButtons" class="call-buttons" style="display:none;">
                    <button class="call-btn" onclick="startCall('audio')">📞</button>
                    <button class="call-btn" onclick="startCall('video')">📹</button>
                </div>
            </div>
            
            <div class="messages" id="messages">
                <div class="welcome">
                    <div class="welcome-icon">🐱</div>
                    <h3>Добро пожаловать!</h3>
                    <p>Введите имя и начните общение</p>
                </div>
            </div>
            
            <div class="input-area">
                <input type="text" id="messageInput" placeholder="Напишите сообщение..." autocomplete="off">
                <button id="sendBtn" onclick="sendMessage()">📤 Отправить</button>
            </div>
        </main>
    </div>

    <!-- Модальное окно звонка -->
    <div class="call-modal" id="callModal">
        <div class="call-container">
            <div class="call-header">
                <span id="callPartnerName">Звонок...</span>
                <span id="callStatus" class="call-status">⏳ Ожидание...</span>
                <button class="call-add-btn" onclick="showAddParticipant()">➕</button>
            </div>
            <div class="call-video-container">
                <video id="remoteVideo" autoplay playsinline class="remote-video"></video>
                <video id="localVideo" autoplay muted playsinline class="local-video"></video>
                <div class="call-avatar" id="callAvatar">🐱</div>
                <div class="call-participants" id="callParticipants"></div>
                <div class="call-controls-overlay">
                    <button class="call-control-btn" id="muteBtn" onclick="toggleAudio()">🎤</button>
                    <button class="call-control-btn" id="videoBtn" onclick="toggleVideo()">📹</button>
                    <button class="call-control-btn end-call" onclick="endCall()">📞</button>
                </div>
            </div>
            <div class="call-controls-bottom">
                <div class="call-timer" id="callTimer">00:00</div>
            </div>
        </div>
    </div>

    <!-- Входящий звонок -->
    <div class="incoming-call" id="incomingCall">
        <div class="incoming-call-content">
            <div class="incoming-call-avatar">🐱</div>
            <div class="incoming-call-info">
                <span id="incomingCaller">Кто-то</span>
                <span>📞 Входящий звонок</span>
            </div>
            <div class="incoming-call-actions">
                <button class="incoming-call-btn accept" onclick="acceptCall()">✅ Ответить</button>
                <button class="incoming-call-btn reject" onclick="rejectCall()">❌ Отклонить</button>
            </div>
        </div>
    </div>

    <!-- Добавление участников -->
    <div class="add-participant-modal" id="addParticipantModal">
        <div class="add-participant-content">
            <button class="add-participant-close" onclick="closeAddParticipant()">✕</button>
            <h3>🐱 Добавить участников</h3>
            <div class="add-participant-list" id="addParticipantList"></div>
        </div>
    </div>
	<script>
    // ========== ГЛОБАЛЬНЫЕ ПЕРЕМЕННЫЕ ==========
    var ws = null;
    var currentUser = { id: '', username: '' };
    var currentChat = 'general';
    var selectedUser = null;
    var users = {};
    var generalMessages = [];
    var privateMessages = {};

    // ========== ПОДКЛЮЧЕНИЕ ==========
    function connect() {
        var name = prompt('Как вас зовут? 🐱', 'Пушистик');
        if (!name) {
            location.reload();
            return;
        }
        currentUser.username = name;
        document.getElementById('userName').textContent = name;
        document.getElementById('userAvatar').textContent = '😺';

        var protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
        var wsUrl = protocol + '//' + location.host + '/ws';
        console.log('Подключение к:', wsUrl);

        ws = new WebSocket(wsUrl);

        ws.onopen = function() {
            console.log('✅ WebSocket подключен');
            ws.send(JSON.stringify({ type: 'join', content: name }));
        };

        ws.onmessage = function(e) {
            try {
                var msg = JSON.parse(e.data);
                console.log('Получено:', msg.type);
                handleMessage(msg);
            } catch(err) {
                console.error('Ошибка:', err);
            }
        };

        ws.onclose = function() {
            console.log('❌ WebSocket отключен');
            setTimeout(function() {
                if (confirm('Соединение потеряно. Переподключиться?')) {
                    connect();
                }
            }, 3000);
        };

        ws.onerror = function(err) {
            console.error('Ошибка WebSocket:', err);
        };
    }

    // ========== ОБРАБОТКА ==========
    function handleMessage(msg) {
        if (msg.type === 'system') {
            addSystemMessage(msg.content);
        } else if (msg.type === 'users') {
            updateUsers(JSON.parse(msg.content));
        } else if (msg.type === 'message') {
            generalMessages.push(msg);
            if (currentChat === 'general') addMessage(msg);
        } else if (msg.type === 'private') {
            var pid = msg.from === currentUser.id ? msg.to : msg.from;
            if (!privateMessages[pid]) privateMessages[pid] = [];
            privateMessages[pid].push(msg);
            if (currentChat === 'private' && selectedUser === pid) addMessage(msg);
        } else if (msg.type === 'userid') {
            currentUser.id = msg.content;
            console.log('User ID:', currentUser.id);
        }
    }

    // ========== ПОЛЬЗОВАТЕЛИ ==========
    function updateUsers(list) {
        users = {};
        for (var i = 0; i < list.length; i++) {
            if (list[i].id !== currentUser.id) {
                users[list[i].id] = list[i];
            }
        }

        var container = document.getElementById('onlineUsers');
        var keys = Object.keys(users);

        if (keys.length === 0) {
            container.innerHTML = '<div class="empty">🐱 Никого нет</div>';
            return;
        }

        var html = '';
        for (var j = 0; j < keys.length; j++) {
            var id = keys[j];
            html += '<div class="user-item" onclick="selectPrivate(\'' + id + '\', \'' + escapeHtml(users[id].username) + '\')">' +
                '<div class="user-avatar-sm">😺</div>' +
                '<span>' + escapeHtml(users[id].username) + '</span>' +
                '</div>';
        }
        container.innerHTML = html;
    }

    // ========== ЧАТ ==========
    function selectPrivate(id, name) {
        selectedUser = id;
        currentChat = 'private';
        document.getElementById('chatTitle').textContent = 'Чат с ' + escapeHtml(name);
        document.getElementById('callButtons').style.display = 'flex';
        document.getElementById('messages').innerHTML = '';

        var msgs = privateMessages[id] || [];
        if (msgs.length === 0) {
            document.getElementById('messages').innerHTML = '<div class="welcome"><div class="welcome-icon">🔒</div><h3>Приватный чат</h3></div>';
        } else {
            for (var i = 0; i < msgs.length; i++) {
                addMessage(msgs[i]);
            }
        }
        closeSidebar();
    }

    function switchChat(type) {
        if (type === 'general') {
            currentChat = 'general';
            selectedUser = null;
            document.getElementById('chatTitle').textContent = 'Общий чат';
            document.getElementById('callButtons').style.display = 'none';
            document.getElementById('messages').innerHTML = '';

            if (generalMessages.length === 0) {
                document.getElementById('messages').innerHTML = '<div class="welcome"><div class="welcome-icon">🐱</div><h3>Добро пожаловать!</h3></div>';
            } else {
                for (var i = 0; i < generalMessages.length; i++) {
                    addMessage(generalMessages[i]);
                }
            }
        }
    }

    function addMessage(msg) {
        var container = document.getElementById('messages');
        var welcome = container.querySelector('.welcome');
        if (welcome) welcome.remove();

        var isOwn = msg.from === currentUser.id;
        var div = document.createElement('div');
        div.className = 'message ' + (isOwn ? 'own' : 'other');
        div.innerHTML = '<div class="message-name">' + (isOwn ? 'Вы' : escapeHtml(msg.name)) + ' <span class="message-time">' + (msg.time || '') + '</span></div>' +
            '<div>' + escapeHtml(msg.content) + '</div>';
        container.appendChild(div);
        container.scrollTop = container.scrollHeight;
    }

    function addSystemMessage(content) {
        var container = document.getElementById('messages');
        var welcome = container.querySelector('.welcome');
        if (welcome) welcome.remove();
        var div = document.createElement('div');
        div.className = 'system';
        div.textContent = content;
        container.appendChild(div);
        container.scrollTop = container.scrollHeight;
    }

    // ========== ОТПРАВКА СООБЩЕНИЯ ==========
    function sendMessage() {
        var input = document.getElementById('messageInput');
        if (!input) {
            console.error('Поле ввода не найдено');
            return;
        }

        var content = input.value.trim();
        if (!content) return;

        if (!ws || ws.readyState !== WebSocket.OPEN) {
            alert('Нет соединения с сервером');
            return;
        }

        var msg;
        if (currentChat === 'general') {
            msg = { type: 'message', content: content };
        } else if (currentChat === 'private' && selectedUser) {
            msg = { type: 'private', to: selectedUser, content: content };
        } else {
            alert('Выберите пользователя для личного чата');
            return;
        }

        ws.send(JSON.stringify(msg));
        input.value = '';
    }

    // ========== УПРАВЛЕНИЕ САЙДБАРОМ ==========
    function toggleSidebar() {
        var sidebar = document.getElementById('sidebar');
        var overlay = document.getElementById('overlay');
        sidebar.classList.toggle('open');
        overlay.classList.toggle('show');
    }

    function closeSidebar() {
        var sidebar = document.getElementById('sidebar');
        var overlay = document.getElementById('overlay');
        sidebar.classList.remove('open');
        overlay.classList.remove('show');
    }

    // ========== ЗВОНКИ ==========
    function startCall(type) {
        if (!selectedUser) {
            alert('Сначала выберите пользователя');
            return;
        }
        alert('📞 ' + (type === 'audio' ? 'Аудио' : 'Видео') + ' звонок в разработке');
    }

    // ========== ВСПОМОГАТЕЛЬНЫЕ ==========
    function escapeHtml(text) {
        var div = document.createElement('div');
        div.textContent = text;
        return div.innerHTML;
    }

    // ========== ОБРАБОТЧИКИ ==========
    document.addEventListener('DOMContentLoaded', function() {
        // Поле ввода - Enter
        var input = document.getElementById('messageInput');
        if (input) {
            input.addEventListener('keypress', function(e) {
                if (e.key === 'Enter') {
                    e.preventDefault();
                    sendMessage();
                }
            });
        }

        // Кнопка отправки
        var sendBtn = document.getElementById('sendBtn');
        if (sendBtn) {
            sendBtn.addEventListener('click', function(e) {
                e.preventDefault();
                sendMessage();
            });
        }

        // Кнопка меню (котик)
        var menuBtn = document.querySelector('.menu-toggle');
        if (menuBtn) {
            menuBtn.addEventListener('click', function(e) {
                e.preventDefault();
                toggleSidebar();
            });
        }

        // Оверлей
        var overlay = document.getElementById('overlay');
        if (overlay) {
            overlay.addEventListener('click', function() {
                closeSidebar();
            });
        }
    });

    // ========== ЗАПУСК ==========
    console.log('🚀 Запуск Pushistiks Team');
    connect();
</script>
    
</body>
</html>`
}
