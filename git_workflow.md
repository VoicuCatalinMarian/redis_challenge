# 🧠 Git Workflow – CodeCrafters + GitHub (2 PC-uri)

## 🔧 Setup (o singură dată)

```bash
# origin = CodeCrafters (IMPORTANT)
git remote add origin https://git.codecrafters.io/<repo>

# github = backup-ul tău
git remote add github https://github.com/<user>/<repo>.git
```

---

## 🟢 START SESIUNE (OBLIGATORIU)

```bash
git pull origin master
# aduce ultimele modificări din CodeCrafters
# evită erori de tip "fetch first"
```

```bash
git pull github master
# (opțional) sincronizează cu GitHub dacă ai lucrat de pe alt PC
```

---

## 💻 WORK (în timpul lucrului)

```bash
git add .
# adaugă modificările

git commit -m "mesaj clar"
# salvează modificările local
```

---

## 🔴 END SESIUNE

```bash
git push origin master
# trimite codul la CodeCrafters (FOARTE IMPORTANT)
```

```bash
codecrafters submit
# trimite soluția pentru evaluare
```

```bash
git push github master
# backup pe GitHub (recomandat)
```

---

## ⚠️ ERORI COMUNE

### ❌ Eroare:

```
! [rejected] (fetch first)
```

### ✅ Soluție:

```bash
git pull origin master --allow-unrelated-histories
# combină istoricul local cu cel din CodeCrafters

git push origin master
# retry push
```

---

## 🔥 REGULI DE AUR

* ❗ ÎNTOTDEAUNA rulează:

  ```bash
  git pull origin master
  ```

  înainte de push

* ❗ CodeCrafters (`origin`) = sursa principală

* ❗ GitHub = doar backup

* ❗ Nu lucra pe 2 PC-uri fără `pull` înainte

---

## 🏁 FLOW SIMPLU

```bash
# START
git pull origin master

# WORK
git add .
git commit -m "..."

# END
git push origin master
codecrafters submit
git push github master
```
