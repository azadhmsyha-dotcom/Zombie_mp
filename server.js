// Masiha Zombie — main server: بازی + سرور پشتیبان روم در یک پورت
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = process.env.PORT || 8077;
const GAME_DIR = path.join(__dirname, '..', 'zombie-game');

// ---------- room relay ----------
const rooms = new Map();
function genCode() {
  const chars = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
  let c;
  do { c=''; for(let i=0;i<5;i++) c+=chars[Math.floor(Math.random()*chars.length)]; } while(rooms.has(c));
  return c;
}
function relay(code, fromPid, data) {
  const room = rooms.get(code);
  if(!room) return;
  const out = JSON.stringify({ t:'msg', from:fromPid, d:data });
  for(const [pid,w] of room.members) {
    if(pid===fromPid
