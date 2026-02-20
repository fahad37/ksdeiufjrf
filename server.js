const express = require("express")
const nodemailer = require("nodemailer")
const multer = require("multer")
const { EventEmitter } = require("events")
const crypto = require("crypto")
const fs = require("fs")
const http = require("http")
const https = require("https")
const path = require("path")

const app = express()
const upload = multer({ storage: multer.memoryStorage() })

const jobs = new Map()
const history = []
const dailyCounts = new Map()

const MAX_DAILY = 1000
const SEND_DELAY_MS = 200

app.use((req, res, next) => {
  const origin = req.headers.origin
  const allowed = String(process.env.ALLOWED_ORIGINS || "*")
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean)
  if (!origin) {
    res.setHeader("Access-Control-Allow-Origin", "*")
  } else if (allowed.includes("*") || allowed.includes(origin)) {
    res.setHeader("Access-Control-Allow-Origin", origin)
  }
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
  res.setHeader("Access-Control-Allow-Headers", "Content-Type")
  if (req.method === "OPTIONS") {
    return res.sendStatus(204)
  }
  next()
})

const staticRoot = fs.existsSync(path.join(__dirname, "public"))
  ? path.join(__dirname, "public")
  : __dirname
app.use(express.static(staticRoot))

app.get("/api/history", (req, res) => {
  res.json(history.slice(-100).reverse())
})

app.get("/api/stream/:jobId", (req, res) => {
  const job = jobs.get(req.params.jobId)
  if (!job) {
    return res.status(404).end()
  }
  res.setHeader("Content-Type", "text/event-stream")
  res.setHeader("Cache-Control", "no-cache")
  res.setHeader("Connection", "keep-alive")
  res.flushHeaders()

  const sendSnapshot = () => {
    res.write(`event: snapshot\ndata: ${JSON.stringify({
      id: job.id,
      total: job.total,
      sent: job.sent,
      failed: job.failed,
      status: job.status,
      results: job.results
    })}\n\n`)
  }

  sendSnapshot()

  const handler = (payload) => {
    res.write(`event: update\ndata: ${JSON.stringify(payload)}\n\n`)
    if (payload.status === "completed") {
      res.end()
    }
  }

  job.emitter.on("update", handler)

  req.on("close", () => {
    job.emitter.off("update", handler)
  })
})

app.post("/api/send", upload.array("attachments"), async (req, res) => {
  try {
    const senderEmail = String(req.body.senderEmail || "").trim()
    const appPassword = String(req.body.appPassword || "").trim()
    const recipientsRaw = String(req.body.recipients || "[]")
    const subject = String(req.body.subject || "").trim()
    const html = String(req.body.html || "").trim()

    const recipients = parseRecipients(recipientsRaw)
    const invalidRecipients = recipients.invalid
    const validRecipients = recipients.valid

    if (!isValidEmail(senderEmail)) {
      return res.status(400).json({ error: "Invalid sender email." })
    }
    if (!appPassword) {
      return res.status(400).json({ error: "App password is required." })
    }
    if (!subject) {
      return res.status(400).json({ error: "Subject is required." })
    }
    if (!html) {
      return res.status(400).json({ error: "Email body is required." })
    }
    if (validRecipients.length === 0) {
      return res.status(400).json({ error: "No valid recipient emails provided.", invalidRecipients })
    }

    const dailyKey = `${senderEmail}|${currentDateKey()}`
    const used = dailyCounts.get(dailyKey) || 0
    if (used + validRecipients.length > MAX_DAILY) {
      return res.status(429).json({
        error: "Daily sending limit exceeded.",
        limit: MAX_DAILY,
        remaining: Math.max(0, MAX_DAILY - used)
      })
    }

    const transporter = nodemailer.createTransport({
      service: "gmail",
      auth: { user: senderEmail, pass: appPassword }
    })

    try {
      await transporter.verify()
    } catch (error) {
      return res.status(401).json({ error: "SMTP authentication failed." })
    }

    const jobId = crypto.randomUUID()
    const emitter = new EventEmitter()
    const job = {
      id: jobId,
      senderEmail,
      subject,
      total: validRecipients.length,
      sent: 0,
      failed: 0,
      status: "sending",
      startTime: new Date().toISOString(),
      endTime: null,
      results: [],
      emitter
    }
    jobs.set(jobId, job)

    res.json({ jobId, invalidRecipients })

    const attachments = (req.files || []).map((file) => ({
      filename: file.originalname,
      content: file.buffer,
      contentType: file.mimetype
    }))

    await sendBatch({
      transporter,
      job,
      recipients: validRecipients,
      subject,
      html,
      attachments,
      dailyKey
    })
  } catch (error) {
    res.status(500).json({ error: "Unexpected server error." })
  }
})

async function sendBatch({ transporter, job, recipients, subject, html, attachments, dailyKey }) {
  for (const recipient of recipients) {
    const personalizedSubject = applyTemplate(subject, recipient)
    const personalizedHtml = applyTemplate(html, recipient)
    const result = {
      email: recipient.email,
      name: recipient.name || null,
      status: "pending",
      messageId: null,
      error: null
    }
    try {
      const info = await transporter.sendMail({
        from: job.senderEmail,
        to: recipient.email,
        subject: personalizedSubject,
        html: personalizedHtml,
        attachments
      })
      result.status = "sent"
      result.messageId = info.messageId || null
      job.sent += 1
      dailyCounts.set(dailyKey, (dailyCounts.get(dailyKey) || 0) + 1)
    } catch (error) {
      result.status = "failed"
      result.error = error.message || "Send failed"
      job.failed += 1
    }
    job.results.push(result)
    job.emitter.emit("update", {
      id: job.id,
      sent: job.sent,
      failed: job.failed,
      total: job.total,
      status: job.sent + job.failed === job.total ? "completed" : "sending",
      result
    })
    await delay(SEND_DELAY_MS)
  }

  job.status = "completed"
  job.endTime = new Date().toISOString()
  history.push({
    id: job.id,
    senderEmail: job.senderEmail,
    subject: job.subject,
    total: job.total,
    sent: job.sent,
    failed: job.failed,
    startTime: job.startTime,
    endTime: job.endTime
  })
}

function parseRecipients(recipientsRaw) {
  let list = []
  try {
    const parsed = JSON.parse(recipientsRaw)
    if (Array.isArray(parsed)) {
      list = parsed.map((item) => normalizeRecipient(item)).filter(Boolean)
    }
  } catch (error) {
    list = String(recipientsRaw || "")
      .split(/[\n,;]/)
      .map((item) => normalizeRecipient(item))
      .filter(Boolean)
  }
  const uniqueMap = new Map()
  for (const item of list) {
    if (!uniqueMap.has(item.email)) {
      uniqueMap.set(item.email, item)
    } else if (item.name && !uniqueMap.get(item.email).name) {
      uniqueMap.set(item.email, item)
    }
  }
  const unique = Array.from(uniqueMap.values())
  const valid = unique.filter((item) => isValidEmail(item.email))
  const invalid = unique
    .filter((item) => !isValidEmail(item.email))
    .map((item) => item.email)
  return { valid, invalid }
}

function normalizeRecipient(item) {
  if (!item) return null
  if (typeof item === "string") {
    const value = item.trim()
    if (!value) return null
    const angle = value.match(/^(.*)<([^>]+)>$/)
    if (angle) {
      return { name: angle[1].trim() || null, email: angle[2].trim() }
    }
    const spaced = value.match(/^(.*)\s+([^\s@]+@[^\s@]+\.[^\s@]+)$/)
    if (spaced) {
      return { name: spaced[1].trim() || null, email: spaced[2].trim() }
    }
    return { name: null, email: value }
  }
  if (typeof item === "object") {
    const email = String(item.email || "").trim()
    const name = String(item.name || "").trim()
    if (!email) return null
    return { name: name || null, email }
  }
  return null
}

function isValidEmail(email) {
  return /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)
}

function applyTemplate(text, recipient) {
  const email = recipient.email
  const name = recipient.name || email.split("@")[0]
  const firstName = name.split(/\s+/)[0] || name
  return String(text || "")
    .replace(/{{\s*name\s*}}/gi, name)
    .replace(/{{\s*first_name\s*}}/gi, firstName)
    .replace(/{{\s*email\s*}}/gi, email)
}

function currentDateKey() {
  const now = new Date()
  return `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, "0")}-${String(
    now.getDate()
  ).padStart(2, "0")}`
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

const port = process.env.PORT || 3000
const httpsKeyPath = process.env.HTTPS_KEY_PATH
const httpsCertPath = process.env.HTTPS_CERT_PATH

http.createServer(app).listen(port, () => {
  console.log(`Server running on http://localhost:${port}`)
})

if (httpsKeyPath && httpsCertPath && fs.existsSync(httpsKeyPath) && fs.existsSync(httpsCertPath)) {
  const key = fs.readFileSync(httpsKeyPath)
  const cert = fs.readFileSync(httpsCertPath)
  https.createServer({ key, cert }, app).listen(Number(port) + 1, () => {
    console.log(`Server running on https://localhost:${Number(port) + 1}`)
  })
}
