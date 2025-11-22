const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
require('dotenv').config();

const app = express();
app.use(cors());

const server = http.createServer(app);

const io = new Server(server, {
    cors: {
        origin: process.env.CLIENT_URL || "http://localhost:5173",
        methods: ["GET", "POST"]
    }
});

// State
let waitingQueue = [];
let activePairs = new Map(); // socketId -> partnerSocketId

io.on('connection', (socket) => {
    console.log(`User Connected: ${socket.id}`);

    // Broadcast live user count
    io.emit('users_count', io.engine.clientsCount);

    socket.on('join_queue', (userData) => {
        // If already in queue or paired, ignore
        if (waitingQueue.find(u => u.id === socket.id) || activePairs.has(socket.id)) return;

        console.log(`${userData.displayName} joined queue`);

        if (waitingQueue.length > 0) {
            // Match found!
            const partner = waitingQueue.shift();
            const partnerSocket = io.sockets.sockets.get(partner.id);

            if (partnerSocket) {
                // Create pair
                activePairs.set(socket.id, partner.id);
                activePairs.set(partner.id, socket.id);

                // Notify both users
                socket.emit('match_found', { partnerName: partner.displayName });
                partnerSocket.emit('match_found', { partnerName: userData.displayName });
            } else {
                // Partner disconnected while in queue, put current user in queue
                waitingQueue.push({ id: socket.id, displayName: userData.displayName });
            }
        } else {
            // No one waiting, add to queue
            waitingQueue.push({ id: socket.id, displayName: userData.displayName });
        }
    });

    socket.on('send_message', (data) => {
        const partnerId = activePairs.get(socket.id);
        if (partnerId) {
            io.to(partnerId).emit('receive_message', data);
        }
    });

    socket.on('skip', () => {
        const partnerId = activePairs.get(socket.id);
        if (partnerId) {
            // Notify partner
            io.to(partnerId).emit('partner_disconnected');
            activePairs.delete(partnerId);
        }
        activePairs.delete(socket.id);

        // Remove from queue if there
        waitingQueue = waitingQueue.filter(u => u.id !== socket.id);
    });

    socket.on('disconnect', () => {
        console.log('User Disconnected', socket.id);

        // Handle active match
        const partnerId = activePairs.get(socket.id);
        if (partnerId) {
            io.to(partnerId).emit('partner_disconnected');
            activePairs.delete(partnerId);
        }
        activePairs.delete(socket.id);

        // Remove from queue
        waitingQueue = waitingQueue.filter(u => u.id !== socket.id);

        // Update user count
        io.emit('users_count', io.engine.clientsCount);
    });
});

const PORT = process.env.PORT || 3001;

server.listen(PORT, () => {
    console.log(`SERVER RUNNING ON PORT ${PORT}`);
});
