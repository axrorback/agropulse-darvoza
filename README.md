# AgroPulse Darvoza

Revers darvozani brauzerdan boshqaradigan Go server. Brauzer bilan faqat WebSocket, Raspberry Pi (`DTU253`) bilan MQTT orqali gaplashadi. GPIO bilan Pi'dagi Python skript ishlaydi, u o'z joyida qoladi.

```
brauzer  <-- ws/wss -->  bu server  <-- MQTT -->  Raspberry Pi (rele va datchiklar)
```

| Yo'nalish | Rele | Datchik |
|---|---|---|
| Ochish | 1 (GPIO 17) | yuqori (GPIO 20) |
| Yopish | 2 (GPIO 27) | pastki (GPIO 21) |

## Ishga tushirish

```bash
cp .env.example .env   # broker, login va parolni yozing
go run .
```

Keyin `http://localhost:8080` ni oching. `.env` Git'ga kirmaydi.

WSS uchun sahifa HTTPS orqali ochilishi kerak: serverni HTTPS proxy ortiga qo'ying yoki `TLS_CERT_FILE` va `TLS_KEY_FILE` bering. Proxy `Upgrade` va asl `Host` sarlavhalarini o'tkazishi shart.

> Sahifada login yo'q. Manzilga kira olgan har kim darvozani boshqara oladi, shuning uchun internetga ochishdan oldin himoya qo'ying.

## Xavfsizlik qoidalari

- Harakat vaqtida yo'nalish almashsa, server avval ishlayotgan releni o'chiradi, tasdiqni kutadi, `REVERSE_DELAY` o'tgach ikkinchisini yoqadi.
- STOP kutib turgan harakatni bekor qiladi va ikkala relega `OFF` yuboradi.
- Datchik ishlagan, rele qulflangan yoki holat noma'lum bo'lsa, ochish/yopish yuborilmaydi.
- Aloqa uzilganda berilgan `ON` keyinroq o'zicha ketib qolmaydi.
- Datchik ishlaganda Pi releni qulflaydi. Darvoza datchikdan ketgach qulf sahifadan yechiladi. Pi skriptida `OFF` ham qulfni yechadi, demak STOP ham.

## WebSocket (`/ws`)

Buyruq:

```json
{"id": "1", "action": "open"}
```

`action`: `open`, `close`, `stop`, `status`, `reset` (`"channel": "1"` yoki `"2"` bilan).

Server har bir buyruqqa qurilma tasdig'idan keyin `ack` qaytaradi:

```json
{"type": "ack", "id": "1", "action": "open", "ok": false, "error": "Qurilma oflayn"}
```

Holat (`"type": "state"`) har o'zgarishda va har 5 soniyada keladi. `gate` qiymatlari: `opening`, `closing`, `open`, `closed`, `stopped`, `fault`, `unknown`.

## Test

```bash
go test -race ./...
```

- Maintainer: **@axrorback**
- Project: **@Agro-Pulse**
