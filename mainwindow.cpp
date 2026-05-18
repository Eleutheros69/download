#include "mainwindow.h"
#include <QVBoxLayout>
#include <QHBoxLayout>
#include <QHeaderView>
#include <QApplication>
#include <QDesktopServices>
#include <QFileInfo>
#include <QRegularExpression>
#include <QEventLoop>
#include <QInputDialog>
#include <QJsonDocument>
#include <QJsonObject>
#include <QJsonArray>
#include <QSettings>

/* ========= 工具函数（大小/速度格式化） ========= */
QString formatSize(qint64 bytes)
{
    if (bytes < 1024) return QString("%1 B").arg(bytes);
    if (bytes < 1024 * 1024) return QString("%1 KB").arg(bytes / 1024.0, 0, 'f', 1);
    if (bytes < 1024LL * 1024 * 1024) return QString("%1 MB").arg(bytes / (1024.0 * 1024), 0, 'f', 1);
    return QString("%1 GB").arg(bytes / (1024.0 * 1024 * 1024), 0, 'f', 2);
}

qint64 parseSizeString(const QString &str)
{
    QString s = str.trimmed();
    qint64 mul = 1;
    if (s.endsWith("KB")) mul = 1024;
    else if (s.endsWith("MB")) mul = 1024 * 1024;
    else if (s.endsWith("GB")) mul = 1024LL * 1024 * 1024;
    s.remove(" B").remove("KB").remove("MB").remove("GB");
    return static_cast<qint64>(s.toDouble() * mul);
}

QString formatSpeed(qint64 bytesPerSec)
{
    if (bytesPerSec < 1024) return QString("%1 B/s").arg(bytesPerSec);
    if (bytesPerSec < 1024 * 1024) return QString("%1 KB/s").arg(bytesPerSec / 1024.0, 0, 'f', 1);
    return QString("%1 MB/s").arg(bytesPerSec / (1024.0 * 1024), 0, 'f', 1);
}

// ==================== ChunkDownloader 实现 ====================
ChunkDownloader::ChunkDownloader(int id, const QUrl &url, const QString &filePath,
                                 qint64 startByte, qint64 endByte,
                                 QMutex *fileMutex,
                                 QAtomicInt *stopFlag,
                                 QAtomicInt *pauseFlag,
                                 QAtomicInt *globalSpeedLimit,
                                 QAtomicInt *activeChunks,
                                 QObject *parent)
    : QObject(parent), m_id(id), m_url(url), m_filePath(filePath),
    m_startByte(startByte), m_endByte(endByte), m_downloadedBytes(0),
    m_fileMutex(fileMutex), m_stopFlag(stopFlag), m_pauseFlag(pauseFlag),
    m_globalSpeedLimit(globalSpeedLimit), m_activeChunks(activeChunks),
    m_nam(nullptr), m_reply(nullptr), m_file(nullptr)
{
}

void ChunkDownloader::startDownload()
{
    m_nam = new QNetworkAccessManager(this);
    m_file = new QFile(m_filePath);
    if (!m_file->open(QIODevice::ReadWrite)) {
        emit errorOccurred(m_id, tr("无法打开文件: %1").arg(m_filePath));
        return;
    }

    const int maxRetries = 3;
    int retryCount = 0;

    // 【修复1】限速计时器改为局部非静态，避免多线程干扰
    QElapsedTimer speedTimer;
    qint64 bytesAccum = 0;
    speedTimer.start();

    while (retryCount <= maxRetries) {
        if (m_stopFlag->loadRelaxed() || m_pauseFlag->loadRelaxed())
            break;

        qint64 rangeStart = m_startByte + m_downloadedBytes;
        qint64 rangeEnd = m_endByte;
        if (rangeStart > rangeEnd) {
            emit finished(m_id);
            return;
        }

        QNetworkRequest request(m_url);
        request.setRawHeader("Range",
                             QString("bytes=%1-%2").arg(rangeStart).arg(rangeEnd).toUtf8());
        request.setAttribute(QNetworkRequest::RedirectPolicyAttribute,
                             QNetworkRequest::NoLessSafeRedirectPolicy);

        m_reply = m_nam->get(request);

        // readyRead 中应用限速、写入文件
        connect(m_reply, &QNetworkReply::readyRead, this, [this, &speedTimer, &bytesAccum]() {
            if (m_stopFlag->loadRelaxed() || m_pauseFlag->loadRelaxed()) {
                m_reply->abort();
                return;
            }

            QByteArray data = m_reply->readAll();
            if (data.isEmpty()) return;

            // 动态限速（令牌桶简化版）
            int speedLimit = m_globalSpeedLimit->loadRelaxed();
            if (speedLimit > 0) {
                int active = m_activeChunks->loadRelaxed();
                if (active < 1) active = 1;
                qint64 perChunkLimit = speedLimit / active;
                if (perChunkLimit > 0) {
                    bytesAccum += data.size();
                    qint64 elapsedMs = speedTimer.elapsed();
                    if (elapsedMs > 200) {
                        qint64 currentSpeed = bytesAccum * 1000 / elapsedMs;
                        if (currentSpeed > perChunkLimit) {
                            qint64 shouldTakeMs = bytesAccum * 1000 / perChunkLimit;
                            qint64 sleepMs = shouldTakeMs - elapsedMs;
                            if (sleepMs > 0)
                                QThread::msleep(sleepMs);
                        }
                        speedTimer.start();
                        bytesAccum = 0;
                    }
                }
            }

            // 写入文件（互斥锁保护）
            {
                QMutexLocker locker(m_fileMutex);
                qint64 writePos = m_startByte + m_downloadedBytes;
                m_file->seek(writePos);
                m_file->write(data);
                m_file->flush();
            }

            m_downloadedBytes += data.size();
            emit progress(m_id, m_downloadedBytes, m_endByte - m_startByte + 1);
        });

        // 请求完成
        connect(m_reply, &QNetworkReply::finished, this, [this, &retryCount]() {
            if (m_stopFlag->loadRelaxed() || m_pauseFlag->loadRelaxed()) {
                m_reply->deleteLater();
                return;
            }
            int statusCode = m_reply->attribute(QNetworkRequest::HttpStatusCodeAttribute).toInt();
            if (statusCode == 206 || statusCode == 200) {
                emit finished(m_id);
            } else {
                QString err = tr("HTTP错误 %1").arg(statusCode);
                emit errorOccurred(m_id, err);
                retryCount = 99; // 不重试HTTP状态错误
            }
            m_reply->deleteLater();
        });

        // 网络错误时重试
        connect(m_reply, &QNetworkReply::errorOccurred, this,
                [this, &retryCount](QNetworkReply::NetworkError errorCode) {
                    Q_UNUSED(errorCode)
                    if (m_stopFlag->loadRelaxed() || m_pauseFlag->loadRelaxed()) {
                        m_reply->deleteLater();
                        return;
                    }
                    if (retryCount < maxRetries) {
                        ++retryCount;
                        m_reply->deleteLater();
                        QThread::msleep(1000);
                    } else {
                        emit errorOccurred(m_id, m_reply->errorString());
                        m_reply->deleteLater();
                    }
                });

        // 事件循环，等待本块完成
        QEventLoop loop;
        connect(m_reply, &QNetworkReply::finished, &loop, &QEventLoop::quit);
        connect(this, &ChunkDownloader::finished, &loop, &QEventLoop::quit);
        connect(this, &ChunkDownloader::errorOccurred, &loop, &QEventLoop::quit);
        loop.exec();

        if (m_reply) {
            m_reply->deleteLater();
            m_reply = nullptr;
        }
    }

    m_file->close();
    delete m_file;
    m_file = nullptr;
}

// ==================== DownloadTask 实现 ====================
DownloadTask::DownloadTask(const QUrl &url, const QString &saveDir,
                           int threadCount, QObject *parent)
    : QObject(parent), m_url(url), m_savePath(saveDir), m_totalSize(-1),
    m_threadCount(threadCount), m_status(Waiting),
    m_globalSpeedLimit(0), m_activeChunks(0),
    m_downloadedBytes(0), m_lastDownloadedBytes(0), m_currentSpeed(0),
    m_probeDone(false)
{
    QString path = url.path();
    m_fileName = path.section('/', -1);
    if (m_fileName.isEmpty())
        m_fileName = "download.bin";
    m_savePath = saveDir + "/" + m_fileName;
}

DownloadTask::~DownloadTask()
{
    cancel(false);
}

void DownloadTask::start()
{
    if (m_status == Downloading) return;
    if (!m_probeDone) {
        probeAndStart();
    } else {
        beginDownload();
    }
}

void DownloadTask::probeAndStart()
{
    QPointer<DownloadTask> self(this);
    QtConcurrent::run([self]() {
        if (!self) return;

        QNetworkAccessManager nam;
        QNetworkRequest request(self->m_url);
        request.setAttribute(QNetworkRequest::RedirectPolicyAttribute,
                             QNetworkRequest::NoLessSafeRedirectPolicy);

        // 【修复2】使用普通指针，手动删除，避免 QScopedPointer 提前释放
        QNetworkReply *reply = nam.head(request);
        QEventLoop loop;
        QObject::connect(reply, &QNetworkReply::finished, &loop, &QEventLoop::quit);
        loop.exec();

        qint64 totalSize = -1;
        bool supportRange = false;
        QString errMsg;

        if (reply->error() == QNetworkReply::NoError) {
            totalSize = reply->header(QNetworkRequest::ContentLengthHeader).toLongLong();
            QString acceptRanges = reply->rawHeader("Accept-Ranges");
            supportRange = acceptRanges.contains("bytes", Qt::CaseInsensitive);
        } else {
            errMsg = reply->errorString();
        }
        reply->deleteLater();

        // 回调主线程
        QMetaObject::invokeMethod(self.data(), [self, totalSize, supportRange, errMsg]() {
            if (!self) return;
            if (!errMsg.isEmpty()) {
                emit self->error(tr("探测失败: %1").arg(errMsg));
                self->m_status = Failed;
                emit self->statusChanged(self->m_status);
                return;
            }
            self->m_totalSize = totalSize;
            if (!supportRange || totalSize <= 0) {
                self->m_threadCount = 1;   // 服务器不支持Range时降为单线程
            }
            self->m_probeDone = true;
            self->beginDownload();
        }, Qt::QueuedConnection);
    });
}

void DownloadTask::beginDownload()
{
    if (m_status == Downloading) return;

    if (m_chunkInfos.isEmpty()) {
        calculateChunkRanges();
    }

    m_stopFlag.storeRelaxed(0);
    m_pauseFlag.storeRelaxed(0);
    m_activeChunks.storeRelaxed(m_chunkInfos.size());
    m_speedTimer.start();
    m_lastDownloadedBytes = m_downloadedBytes;

    QFile file(m_savePath);
    if (!file.exists()) {
        file.open(QIODevice::WriteOnly);
        file.close();
    }

    for (int i = 0; i < m_chunkInfos.size(); ++i) {
        const auto &info = m_chunkInfos.at(i);
        if (info.start + info.downloaded > info.end)
            continue;   // 该块已完成

        auto *chunk = new ChunkDownloader(
            i, m_url, m_savePath,
            info.start, info.end,
            &m_fileMutex,
            &m_stopFlag,
            &m_pauseFlag,
            &m_globalSpeedLimit,
            &m_activeChunks,
            nullptr
            );
        chunk->setDownloadedBytes(info.downloaded);

        auto *thread = new QThread(this);
        chunk->moveToThread(thread);

        connect(chunk, &ChunkDownloader::progress,
                this, &DownloadTask::onChunkProgress);
        connect(chunk, &ChunkDownloader::finished,
                this, &DownloadTask::onChunkFinished);
        connect(chunk, &ChunkDownloader::errorOccurred,
                this, &DownloadTask::onChunkError);

        connect(thread, &QThread::started, chunk, &ChunkDownloader::startDownload);
        connect(chunk, &ChunkDownloader::finished, thread, &QThread::quit);
        connect(chunk, &ChunkDownloader::errorOccurred, thread, &QThread::quit);
        connect(thread, &QThread::finished, chunk, &QObject::deleteLater);

        m_chunks.append(chunk);
        m_threads.append(thread);
        thread->start();
    }

    m_status = Downloading;
    emit statusChanged(m_status);
}

void DownloadTask::pause()
{
    if (m_status != Downloading) return;
    m_pauseFlag.storeRelaxed(1);

    for (auto *thread : m_threads) {
        thread->quit();
        thread->wait(3000);
    }

    for (int i = 0; i < m_chunks.size(); ++i) {
        if (i < m_chunkInfos.size()) {
            m_chunkInfos[i].downloaded = m_chunks[i]->downloadedBytes();
        }
    }

    stopAllChunks();
    m_status = Paused;
    emit statusChanged(m_status);
}

void DownloadTask::resume()
{
    if (m_status != Paused) return;
    beginDownload();
}

void DownloadTask::cancel(bool deleteFile)
{
    m_stopFlag.storeRelaxed(1);
    m_pauseFlag.storeRelaxed(1);

    for (auto *thread : m_threads) {
        thread->quit();
        thread->wait(2000);
    }

    stopAllChunks();

    if (deleteFile) {
        QFile::remove(m_savePath);
    }

    m_status = Failed;
    emit statusChanged(m_status);
}

void DownloadTask::stopAllChunks()
{
    for (auto *thread : m_threads) {
        if (thread->isRunning()) {
            thread->quit();
            thread->wait(2000);
        }
        delete thread;
    }
    m_threads.clear();
    m_chunks.clear();
}

void DownloadTask::calculateChunkRanges()
{
    m_chunkInfos.clear();
    if (m_totalSize <= 0 || m_threadCount <= 0) return;

    qint64 chunkSize = m_totalSize / m_threadCount;
    for (int i = 0; i < m_threadCount; ++i) {
        ChunkInfo info;
        info.start = i * chunkSize;
        info.end = (i == m_threadCount - 1) ? m_totalSize - 1 : (i + 1) * chunkSize - 1;
        info.downloaded = 0;
        m_chunkInfos.append(info);
    }
}

void DownloadTask::onChunkProgress(int id, qint64 received, qint64)
{
    if (id >= m_chunkInfos.size()) return;
    m_chunkInfos[id].downloaded = received;

    qint64 totalDownloaded = 0;
    for (const auto &info : m_chunkInfos) {
        totalDownloaded += info.downloaded;
    }
    m_downloadedBytes = totalDownloaded;

    qint64 elapsedMs = m_speedTimer.elapsed();
    if (elapsedMs >= 1000) {
        qint64 bytesDelta = m_downloadedBytes - m_lastDownloadedBytes;
        m_currentSpeed = bytesDelta * 1000 / elapsedMs;
        m_speedTimer.restart();
        m_lastDownloadedBytes = m_downloadedBytes;
    }

    emit taskProgress(m_downloadedBytes, m_totalSize, m_currentSpeed);
}

void DownloadTask::onChunkFinished(int id)
{
    Q_UNUSED(id)
    bool allDone = true;
    for (const auto &info : m_chunkInfos) {
        if (info.start + info.downloaded <= info.end) {
            allDone = false;
            break;
        }
    }

    if (allDone) {
        QFileInfo fi(m_savePath);
        if (fi.size() == m_totalSize) {
            m_status = Completed;
            emit statusChanged(m_status);
            emit finished();
        } else {
            emit error(tr("文件大小校验失败，预期 %1 字节，实际 %2 字节")
                           .arg(m_totalSize).arg(fi.size()));
            m_status = Failed;
            emit statusChanged(m_status);
        }
        stopAllChunks();
    }
}

void DownloadTask::onChunkError(int id, const QString &errorStr)
{
    Q_UNUSED(id)
    m_status = Failed;
    emit error(errorStr);
    emit statusChanged(m_status);
    m_stopFlag.storeRelaxed(1);
    stopAllChunks();
}

QJsonObject DownloadTask::toJson() const
{
    QJsonObject obj;
    obj["url"] = m_url.toString();
    obj["savePath"] = m_savePath;
    obj["fileName"] = m_fileName;
    obj["totalSize"] = m_totalSize;
    obj["threadCount"] = m_threadCount;
    obj["downloadedBytes"] = m_downloadedBytes;

    QJsonArray chunksArr;
    for (const auto &info : m_chunkInfos) {
        QJsonObject chunkObj;
        chunkObj["start"] = info.start;
        chunkObj["end"] = info.end;
        chunkObj["downloaded"] = info.downloaded;
        chunksArr.append(chunkObj);
    }
    obj["chunks"] = chunksArr;
    obj["probeDone"] = m_probeDone;
    return obj;
}

DownloadTask* DownloadTask::fromJson(const QJsonObject &obj, QObject *parent)
{
    QUrl url(obj["url"].toString());
    QString savePath = obj["savePath"].toString();
    int threadCount = obj["threadCount"].toInt(1);

    auto *task = new DownloadTask(url, QFileInfo(savePath).absolutePath(), threadCount, parent);
    task->m_fileName = QFileInfo(savePath).fileName();
    task->m_savePath = savePath;
    task->m_totalSize = obj["totalSize"].toVariant().toLongLong();
    task->m_downloadedBytes = obj["downloadedBytes"].toVariant().toLongLong();
    task->m_probeDone = obj["probeDone"].toBool(true);

    QJsonArray chunksArr = obj["chunks"].toArray();
    task->m_chunkInfos.clear();
    for (const auto &val : chunksArr) {
        QJsonObject chunkObj = val.toObject();
        ChunkInfo info;
        info.start = chunkObj["start"].toVariant().toLongLong();
        info.end = chunkObj["end"].toVariant().toLongLong();
        info.downloaded = chunkObj["downloaded"].toVariant().toLongLong();
        task->m_chunkInfos.append(info);
    }

    if (task->m_chunkInfos.isEmpty() && task->m_totalSize > 0) {
        task->calculateChunkRanges();
        qint64 remain = task->m_downloadedBytes;
        for (auto &info : task->m_chunkInfos) {
            qint64 blockSize = info.end - info.start + 1;
            if (remain >= blockSize) {
                info.downloaded = blockSize;
                remain -= blockSize;
            } else {
                info.downloaded = remain;
                remain = 0;
            }
        }
    }
    return task;
}

// ==================== MainWindow 实现 ====================
MainWindow::MainWindow(QWidget *parent)
    : QMainWindow(parent), m_maxParallelTasks(5)
{
    setupUi();
    m_statsTimer = new QTimer(this);
    connect(m_statsTimer, &QTimer::timeout, this, &MainWindow::updateGlobalStats);
    m_statsTimer->start(1000);
    loadTasks();
}

MainWindow::~MainWindow()
{
    saveTasks();
    for (auto *task : m_tasks) {
        task->cancel(false);
        task->deleteLater();
    }
}

void MainWindow::setupUi()
{
    setWindowTitle("多线程下载器");
    resize(900, 600);

    QWidget *central = new QWidget(this);
    setCentralWidget(central);
    QVBoxLayout *mainLayout = new QVBoxLayout(central);

    // 工具栏
    QHBoxLayout *toolLayout = new QHBoxLayout();
    m_btnNew = new QPushButton("新建下载");
    m_btnStart = new QPushButton("开始");
    m_btnPause = new QPushButton("暂停");
    m_btnResume = new QPushButton("继续");
    m_btnCancel = new QPushButton("取消/删除");
    m_btnOpenDir = new QPushButton("打开目录");
    m_btnStart->setEnabled(false);
    m_btnPause->setEnabled(false);
    m_btnResume->setEnabled(false);
    m_btnCancel->setEnabled(false);

    toolLayout->addWidget(m_btnNew);
    toolLayout->addWidget(m_btnStart);
    toolLayout->addWidget(m_btnPause);
    toolLayout->addWidget(m_btnResume);
    toolLayout->addWidget(m_btnCancel);
    toolLayout->addWidget(m_btnOpenDir);
    toolLayout->addStretch();

    // 全局限速
    m_chkGlobalLimit = new QCheckBox("全局限速");
    m_spinGlobalLimit = new QSpinBox();
    m_spinGlobalLimit->setRange(0, 102400);
    m_spinGlobalLimit->setSuffix(" KB/s");
    m_spinGlobalLimit->setValue(0);
    m_spinGlobalLimit->setEnabled(false);
    toolLayout->addWidget(m_chkGlobalLimit);
    toolLayout->addWidget(m_spinGlobalLimit);

    mainLayout->addLayout(toolLayout);

    // 下载列表
    m_tableWidget = new QTableWidget(0, 8, this);
    m_tableWidget->setHorizontalHeaderLabels({
        "文件名", "进度", "速度", "已下载/总大小", "剩余时间",
        "线程数", "状态", "操作"
    });
    m_tableWidget->horizontalHeader()->setStretchLastSection(true);
    m_tableWidget->setSelectionBehavior(QAbstractItemView::SelectRows);
    m_tableWidget->setSelectionMode(QAbstractItemView::SingleSelection);
    m_tableWidget->setEditTriggers(QAbstractItemView::NoEditTriggers);
    mainLayout->addWidget(m_tableWidget);

    // 底部统计
    QHBoxLayout *statusLayout = new QHBoxLayout();
    m_lblGlobalSpeed = new QLabel("总速度: 0 B/s");
    m_lblGlobalProgress = new QLabel("总进度: 0%");
    statusLayout->addWidget(m_lblGlobalSpeed);
    statusLayout->addWidget(m_lblGlobalProgress);
    statusLayout->addStretch();
    mainLayout->addLayout(statusLayout);

    // 信号连接
    connect(m_btnNew, &QPushButton::clicked, this, &MainWindow::onNewDownload);
    connect(m_btnStart, &QPushButton::clicked, this, &MainWindow::onStartTask);
    connect(m_btnPause, &QPushButton::clicked, this, &MainWindow::onPauseTask);
    connect(m_btnResume, &QPushButton::clicked, this, &MainWindow::onResumeTask);
    connect(m_btnCancel, &QPushButton::clicked, this, &MainWindow::onCancelTask);
    connect(m_btnOpenDir, &QPushButton::clicked, this, &MainWindow::onOpenFolder);
    connect(m_chkGlobalLimit, &QCheckBox::toggled, this, &MainWindow::onGlobalSpeedLimitToggled);
    connect(m_tableWidget, &QTableWidget::itemSelectionChanged,
            this, &MainWindow::onTableSelectionChanged);
}

void MainWindow::onNewDownload()
{
    QString urlStr = QInputDialog::getText(this, "新建下载", "请输入下载链接 (http/https):");
    if (urlStr.isEmpty()) return;

    QUrl url(urlStr);
    if (!url.isValid()) {
        QMessageBox::warning(this, "错误", "无效的URL");
        return;
    }

    int threads = QInputDialog::getInt(this, "线程数", "线程数 (1-32):", 8, 1, 32);
    QString dir = QFileDialog::getExistingDirectory(this, "选择保存目录", QDir::homePath());
    if (dir.isEmpty()) return;

    auto *task = new DownloadTask(url, dir, threads, this);
    m_tasks.append(task);
    addTaskToList(task);

    connect(task, &DownloadTask::taskProgress, this, [this, task](qint64, qint64, qint64) {
        int row = m_tasks.indexOf(task);
        if (row >= 0) updateTaskRow(row, task);
    });
    connect(task, &DownloadTask::statusChanged, this, [this, task](DownloadTask::TaskStatus) {
        int row = m_tasks.indexOf(task);
        if (row >= 0) updateTaskRow(row, task);
    });
    connect(task, &DownloadTask::error, this, [this](const QString &msg) {
        QMessageBox::warning(this, "下载错误", msg);
    });

    task->start();
}

void MainWindow::onStartTask()
{
    int row = currentTaskRow();
    if (row < 0) return;
    m_tasks[row]->start();
}

void MainWindow::onPauseTask()
{
    int row = currentTaskRow();
    if (row < 0) return;
    m_tasks[row]->pause();
}

void MainWindow::onResumeTask()
{
    int row = currentTaskRow();
    if (row < 0) return;
    m_tasks[row]->resume();
}

void MainWindow::onCancelTask()
{
    int row = currentTaskRow();
    if (row < 0) return;
    if (QMessageBox::question(this, "确认", "确定取消并删除任务及未完成文件？") == QMessageBox::Yes) {
        m_tasks[row]->cancel(true);
        m_tasks[row]->deleteLater();
        m_tasks.removeAt(row);
        m_tableWidget->removeRow(row);
    }
}

void MainWindow::onOpenFolder()
{
    int row = currentTaskRow();
    if (row < 0) return;
    QString dir = QFileInfo(m_tasks[row]->savePath()).absolutePath();
    QDesktopServices::openUrl(QUrl::fromLocalFile(dir));
}

void MainWindow::onGlobalSpeedLimitToggled(bool checked)
{
    m_spinGlobalLimit->setEnabled(checked);
    int limit = checked ? m_spinGlobalLimit->value() * 1024 : 0;
    for (auto *task : m_tasks) {
        task->setSpeedLimit(limit);
    }
}

void MainWindow::onTableSelectionChanged()
{
    int row = currentTaskRow();
    bool hasSelection = (row >= 0);
    m_btnStart->setEnabled(hasSelection);
    m_btnPause->setEnabled(hasSelection);
    m_btnResume->setEnabled(hasSelection);
    m_btnCancel->setEnabled(hasSelection);
    m_btnOpenDir->setEnabled(hasSelection);

    if (hasSelection) {
        auto status = m_tasks[row]->status();
        m_btnStart->setEnabled(status != DownloadTask::Downloading);
        m_btnPause->setEnabled(status == DownloadTask::Downloading);
        m_btnResume->setEnabled(status == DownloadTask::Paused);
    }
}

void MainWindow::updateGlobalStats()
{
    qint64 speedSum = 0;
    qint64 doneSum = 0;
    qint64 totalSum = 0;

    for (int i = 0; i < m_tableWidget->rowCount(); ++i) {
        QString speedText = m_tableWidget->item(i, 2)->text();
        speedText.remove(" MB/s").remove(" KB/s").remove(" B/s");
        double speedVal = speedText.toDouble();
        if (m_tableWidget->item(i, 2)->text().contains("MB"))
            speedVal *= 1024 * 1024;
        else if (m_tableWidget->item(i, 2)->text().contains("KB"))
            speedVal *= 1024;
        speedSum += static_cast<qint64>(speedVal);

        QString sizeText = m_tableWidget->item(i, 3)->text();
        QStringList parts = sizeText.split("/");
        if (parts.size() == 2) {
            doneSum += parseSizeString(parts[0].trimmed());
            totalSum += parseSizeString(parts[1].trimmed());
        }
    }

    m_lblGlobalSpeed->setText(QString("总速度: %1").arg(formatSpeed(speedSum)));
    if (totalSum > 0)
        m_lblGlobalProgress->setText(QString("总进度: %1%").arg(doneSum * 100 / totalSum));
    else
        m_lblGlobalProgress->setText("总进度: --");
}

void MainWindow::addTaskToList(DownloadTask *task)
{
    int row = m_tableWidget->rowCount();
    m_tableWidget->insertRow(row);

    m_tableWidget->setItem(row, 0, new QTableWidgetItem(task->fileName()));
    m_tableWidget->setItem(row, 1, new QTableWidgetItem()); // 进度条 cell
    m_tableWidget->setItem(row, 2, new QTableWidgetItem("0 B/s"));
    m_tableWidget->setItem(row, 3, new QTableWidgetItem("0 / 0"));
    m_tableWidget->setItem(row, 4, new QTableWidgetItem("--"));
    m_tableWidget->setItem(row, 5, new QTableWidgetItem(QString::number(task->threadCount())));
    m_tableWidget->setItem(row, 6, new QTableWidgetItem("等待中"));
    m_tableWidget->setItem(row, 7, new QTableWidgetItem(""));
    updateTaskRow(row, task);
}

void MainWindow::updateTaskRow(int row, DownloadTask *task)
{
    if (row < 0 || row >= m_tableWidget->rowCount()) return;

    // 进度条
    QProgressBar *bar = qobject_cast<QProgressBar*>(m_tableWidget->cellWidget(row, 1));
    if (!bar) {
        bar = new QProgressBar();
        m_tableWidget->setCellWidget(row, 1, bar);
    }
    bar->setRange(0, 100);
    if (task->totalSize() > 0)
        bar->setValue(static_cast<int>(task->downloadedBytes() * 100 / task->totalSize()));
    else
        bar->setValue(0);

    // 速度
    QString speedText = formatSpeed(task->currentSpeed());
    m_tableWidget->item(row, 2)->setText(speedText);

    // 大小
    QString sizeStr = QString("%1 / %2")
                          .arg(formatSize(task->downloadedBytes()))
                          .arg(task->totalSize() > 0 ? formatSize(task->totalSize()) : "未知");
    m_tableWidget->item(row, 3)->setText(sizeStr);

    // 剩余时间
    QString remain = "--";
    qint64 speed = task->currentSpeed();
    if (speed > 0 && task->totalSize() > 0) {
        qint64 remainingBytes = task->totalSize() - task->downloadedBytes();
        qint64 secs = remainingBytes / speed;
        remain = QString("%1:%2:%3").arg(secs/3600, 2, 10, QChar('0'))
                     .arg((secs%3600)/60, 2, 10, QChar('0'))
                     .arg(secs%60, 2, 10, QChar('0'));
    }
    m_tableWidget->item(row, 4)->setText(remain);

    // 状态
    QString statusText;
    switch(task->status()) {
    case DownloadTask::Waiting: statusText = "等待中"; break;
    case DownloadTask::Downloading: statusText = "下载中"; break;
    case DownloadTask::Paused: statusText = "已暂停"; break;
    case DownloadTask::Completed: statusText = "已完成"; break;
    case DownloadTask::Failed: statusText = "失败"; break;
    }
    m_tableWidget->item(row, 6)->setText(statusText);
}

int MainWindow::currentTaskRow() const
{
    auto selected = m_tableWidget->selectionModel()->selectedRows();
    if (selected.isEmpty()) return -1;
    return selected.first().row();
}

void MainWindow::closeEvent(QCloseEvent *event)
{
    saveTasks();
    for (auto *task : m_tasks) {
        if (task->status() == DownloadTask::Downloading)
            task->pause();
    }
    event->accept();
}

void MainWindow::saveTasks()
{
    QJsonArray arr;
    for (auto *task : m_tasks) {
        if (task->status() == DownloadTask::Downloading ||
            task->status() == DownloadTask::Paused ||
            task->status() == DownloadTask::Waiting) {
            arr.append(task->toJson());
        }
    }
    QSettings settings("MyCompany", "MultiDownloader");
    settings.setValue("tasks", QJsonDocument(arr).toJson());
}

void MainWindow::loadTasks()
{
    QSettings settings("MyCompany", "MultiDownloader");
    QByteArray data = settings.value("tasks").toByteArray();
    if (data.isEmpty()) return;

    QJsonDocument doc = QJsonDocument::fromJson(data);
    QJsonArray arr = doc.array();
    for (const auto &val : arr) {
        DownloadTask *task = DownloadTask::fromJson(val.toObject(), this);
        m_tasks.append(task);
        addTaskToList(task);

        connect(task, &DownloadTask::taskProgress, this, [this, task](qint64, qint64, qint64) {
            int row = m_tasks.indexOf(task);
            if (row >= 0) updateTaskRow(row, task);
        });
        connect(task, &DownloadTask::statusChanged, this, [this, task](DownloadTask::TaskStatus) {
            int row = m_tasks.indexOf(task);
            if (row >= 0) updateTaskRow(row, task);
        });

        if (task->status() != DownloadTask::Completed)
            task->pause();   // 之前未完成的任务载入后保持暂停，等待手动继续
    }
}