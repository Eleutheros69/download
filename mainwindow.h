#ifndef MAINWINDOW_H
#define MAINWINDOW_H

#include <QMainWindow>
#include <QTableWidget>
#include <QPushButton>
#include <QLineEdit>
#include <QSpinBox>
#include <QLabel>
#include <QCheckBox>
#include <QProgressBar>
#include <QThread>
#include <QMutex>
#include <QAtomicInt>
#include <QNetworkAccessManager>
#include <QNetworkReply>
#include <QNetworkRequest>
#include <QFile>
#include <QUrl>
#include <QElapsedTimer>
#include <QSettings>
#include <QJsonDocument>
#include <QJsonArray>
#include <QJsonObject>
#include <QTimer>
#include <QCloseEvent>
#include <QMessageBox>
#include <QFileDialog>
#include <QDir>
#include <QtConcurrent>
#include <QPointer>

// 前置声明
class DownloadTask;
class ChunkDownloader;

// ==================== 分块下载器 ====================
class ChunkDownloader : public QObject
{
    Q_OBJECT
public:
    ChunkDownloader(int id, const QUrl &url, const QString &filePath,
                    qint64 startByte, qint64 endByte,
                    QMutex *fileMutex,
                    QAtomicInt *stopFlag,
                    QAtomicInt *pauseFlag,
                    QAtomicInt *globalSpeedLimit,
                    QAtomicInt *activeChunks,
                    QObject *parent = nullptr);

    void setDownloadedBytes(qint64 bytes) { m_downloadedBytes = bytes; }
    qint64 downloadedBytes() const { return m_downloadedBytes; }
    int chunkId() const { return m_id; }

signals:
    void progress(int chunkId, qint64 bytesReceived, qint64 bytesTotal);
    void finished(int chunkId);
    void errorOccurred(int chunkId, const QString &errorString);

public slots:
    void startDownload();

private:
    int m_id;
    QUrl m_url;
    QString m_filePath;
    qint64 m_startByte;
    qint64 m_endByte;
    qint64 m_downloadedBytes;
    QMutex *m_fileMutex;
    QAtomicInt *m_stopFlag;
    QAtomicInt *m_pauseFlag;
    QAtomicInt *m_globalSpeedLimit;
    QAtomicInt *m_activeChunks;

    QNetworkAccessManager *m_nam;
    QNetworkReply *m_reply;
    QFile *m_file;
};

// ==================== 下载任务 ====================
class DownloadTask : public QObject
{
    Q_OBJECT
    Q_PROPERTY(qint64 currentSpeed READ currentSpeed NOTIFY taskProgress)
public:
    enum TaskStatus { Waiting, Downloading, Paused, Completed, Failed };

    DownloadTask(const QUrl &url, const QString &saveDir,
                 int threadCount, QObject *parent = nullptr);
    ~DownloadTask();

    void start();
    void pause();
    void resume();
    void cancel(bool deleteFile = true);

    QUrl url() const { return m_url; }
    QString fileName() const { return m_fileName; }
    QString savePath() const { return m_savePath; }
    qint64 totalSize() const { return m_totalSize; }
    qint64 downloadedBytes() const { return m_downloadedBytes; }
    qint64 currentSpeed() const { return m_currentSpeed; }
    int threadCount() const { return m_threadCount; }
    TaskStatus status() const { return m_status; }
    void setSpeedLimit(int limit) { m_globalSpeedLimit.storeRelaxed(limit); }

    QJsonObject toJson() const;
    static DownloadTask* fromJson(const QJsonObject &obj, QObject *parent = nullptr);

signals:
    void taskProgress(qint64 receivedBytes, qint64 totalBytes, qint64 speed);
    void statusChanged(DownloadTask::TaskStatus status);
    void finished();
    void error(const QString &message);

private slots:
    void onChunkProgress(int id, qint64 received, qint64 total);
    void onChunkFinished(int id);
    void onChunkError(int id, const QString &errorStr);

private:
    void probeAndStart();
    void beginDownload();
    void stopAllChunks();
    void calculateChunkRanges();

    QUrl m_url;
    QString m_fileName;
    QString m_savePath;
    qint64 m_totalSize;
    int m_threadCount;
    TaskStatus m_status;

    QAtomicInt m_stopFlag;
    QAtomicInt m_pauseFlag;
    QAtomicInt m_globalSpeedLimit;
    QAtomicInt m_activeChunks;

    QMutex m_fileMutex;
    QList<ChunkDownloader*> m_chunks;
    QList<QThread*> m_threads;

    struct ChunkInfo {
        qint64 start;
        qint64 end;
        qint64 downloaded;
    };
    QVector<ChunkInfo> m_chunkInfos;

    // 核心数据成员
    qint64 m_downloadedBytes;          // 已下载总字节数
    qint64 m_lastDownloadedBytes;      // 上次速度采样时的已下载量
    qint64 m_currentSpeed;             // 当前瞬时速度
    bool m_probeDone;

    QElapsedTimer m_speedTimer;
};

// ==================== 主窗口 ====================
class MainWindow : public QMainWindow
{
    Q_OBJECT
public:
    MainWindow(QWidget *parent = nullptr);
    ~MainWindow();

protected:
    void closeEvent(QCloseEvent *event) override;

private slots:
    void onNewDownload();
    void onStartTask();
    void onPauseTask();
    void onResumeTask();
    void onCancelTask();
    void onOpenFolder();
    void onGlobalSpeedLimitToggled(bool checked);
    void onTableSelectionChanged();
    void updateGlobalStats();

private:
    void setupUi();
    void saveTasks();
    void loadTasks();
    void addTaskToList(DownloadTask *task);
    void updateTaskRow(int row, DownloadTask *task);
    int currentTaskRow() const;

    QTableWidget *m_tableWidget;
    QPushButton *m_btnNew, *m_btnStart, *m_btnPause, *m_btnResume, *m_btnCancel, *m_btnOpenDir;
    QCheckBox *m_chkGlobalLimit;
    QSpinBox *m_spinGlobalLimit;
    QLabel *m_lblGlobalSpeed, *m_lblGlobalProgress;

    QList<DownloadTask*> m_tasks;
    QTimer *m_statsTimer;
    int m_maxParallelTasks;
};

// 工具函数声明（供 mainwindow.cpp 使用）
QString formatSize(qint64 bytes);
qint64 parseSizeString(const QString &str);
QString formatSpeed(qint64 bytesPerSec);

#endif // MAINWINDOW_H