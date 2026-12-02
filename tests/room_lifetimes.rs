mod support;

use std::time::Duration;

use support::cluster::Cluster;

#[tokio::test(flavor = "multi_thread")]
async fn a_room_closes_when_its_lifetime_runs_out() {
    let cluster = Cluster::start_with(1, &[("ROOM_LIFETIME", "1")]).await;
    let ana = cluster.node(0).guest("Ana").await;
    let mut member = ana.join().await;
    let mut bo = cluster.node(0).guest("Bo").await.join().await;

    member.expect("room_closed").await;
    member.expect_closed().await;
    bo.expect("room_closed").await;

    assert_eq!(
        ana.connect_to(&member.room).await,
        Err(403),
        "a closed Room never reopens"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_closes_when_its_last_member_leaves() {
    let cluster = Cluster::start(1).await;
    let ana = cluster.node(0).guest("Ana").await;
    let member = ana.join().await;
    let room = member.room.clone();

    member.leave().await;

    assert_eq!(ana.connect_to(&room).await, Err(403), "a closed Room never reopens");
    let bo = cluster.node(0).guest("Bo").await.join().await;
    assert_ne!(bo.room, room);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_stays_open_while_any_member_remains() {
    let cluster = Cluster::start(1).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(0).guest("Bo").await.join().await;

    bo.leave().await;

    ana.send("still open").await;
    ana.expect_message("Ana", "still open").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn join_skips_rooms_with_less_than_half_their_lifetime_left() {
    let cluster = Cluster::start_with(1, &[("ROOM_LIFETIME", "4")]).await;
    let ana = cluster.node(0).guest("Ana").await.join().await;

    tokio::time::sleep(Duration::from_millis(2_200)).await;
    let bo = cluster.node(0).guest("Bo").await.join().await;

    assert_ne!(bo.room, ana.room);
}

#[tokio::test(flavor = "multi_thread")]
async fn join_prefers_the_room_with_the_most_lifetime_left() {
    let cluster = Cluster::start_with(1, &[("ROOM_CAPACITY", "2")]).await;
    let node = cluster.node(0);
    let older = node.guest("Ana").await.join().await;
    let bo = node.guest("Bo").await.join().await;
    let newer = node.guest("Cy").await.join().await;
    assert_ne!(newer.room, older.room);

    bo.leave().await;
    let dan = node.guest("Dan").await.join().await;

    assert_eq!(dan.room, newer.room);
}

#[tokio::test(flavor = "multi_thread")]
async fn joining_again_from_an_empty_room_is_a_leave_not_a_closing() {
    let cluster = Cluster::start(1).await;
    let ana = cluster.node(0).guest("Ana").await;
    let mut first = ana.join().await;

    ana.join().await;

    let frames = first.expect_closed().await;
    assert!(!frames.contains(&"room_closed".to_owned()), "got {frames:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn join_still_uses_a_room_with_just_over_half_its_lifetime_left() {
    let cluster = Cluster::start_with(1, &[("ROOM_LIFETIME", "4")]).await;
    let ana = cluster.node(0).guest("Ana").await.join().await;

    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let bo = cluster.node(0).guest("Bo").await.join().await;

    assert_eq!(bo.room, ana.room);
}
