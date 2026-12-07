mod support;

use std::collections::HashSet;

use support::cluster::Cluster;

#[tokio::test(flavor = "multi_thread")]
async fn guests_joining_through_different_nodes_share_rooms() {
    let cluster = Cluster::start(3).await;

    let ana = cluster.node(0).guest("Ana").await.join().await;
    let bo = cluster.node(1).guest("Bo").await.join().await;
    let cy = cluster.node(2).guest("Cy").await.join().await;

    assert_eq!(bo.room, ana.room);
    assert_eq!(cy.room, ana.room);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_one_guest_gets_a_rooms_last_place() {
    for _ in 0..5 {
        let cluster = Cluster::start_with(3, &[("ROOM_CAPACITY", "2")]).await;
        let ana = cluster.node(0).guest("Ana").await.join().await;
        let bo = cluster.node(1).guest("Bo").await;
        let cy = cluster.node(2).guest("Cy").await;

        let (bo, cy) = tokio::join!(bo.join(), cy.join());

        let in_anas_room = [&bo, &cy].iter().filter(|member| member.room == ana.room).count();
        assert_eq!(in_anas_room, 1, "exactly one Guest takes the last place");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_joins_into_full_rooms_open_one_new_room() {
    for _ in 0..5 {
        let cluster = Cluster::start_with(3, &[("ROOM_CAPACITY", "3")]).await;
        let mut full = Vec::new();
        for (index, name) in ["Ana", "Bo", "Cy"].into_iter().enumerate() {
            full.push(cluster.node(index).guest(name).await.join().await);
        }
        let guests = [
            cluster.node(0).guest("Dan").await,
            cluster.node(1).guest("Eve").await,
            cluster.node(2).guest("Fay").await,
        ];

        let (dan, eve, fay) = tokio::join!(guests[0].join(), guests[1].join(), guests[2].join());

        let rooms: HashSet<_> = [&dan.room, &eve.room, &fay.room].into_iter().collect();
        assert_eq!(rooms.len(), 1, "they share one new Room");
        assert_ne!(dan.room, full[0].room);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn joining_again_through_another_node_leaves_the_current_room() {
    let cluster = Cluster::start(3).await;
    let ana = cluster.node(0).guest("Ana").await;
    let first = ana.join().await;

    let second = ana.via(cluster.node(1)).join().await;

    assert_ne!(second.room, first.room, "Ana's first Room emptied and closed");
    assert_eq!(ana.via(cluster.node(2)).connect_to(&first.room).await, Err(403));
}

#[tokio::test(flavor = "multi_thread")]
async fn joining_again_through_another_node_ends_the_previous_connection() {
    let cluster = Cluster::start(3).await;
    let ana = cluster.node(0).guest("Ana").await;
    let mut first = ana.join().await;

    let mut second = ana.via(cluster.node(1)).join().await;

    first.expect_closed().await;
    second.send("moved over").await;
    second.expect_message("Ana", "moved over").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_tab_through_another_node_takes_over_the_member() {
    let cluster = Cluster::start(3).await;
    let ana = cluster.node(0).guest("Ana").await;
    let mut first = ana.join().await;

    let mut second = ana.via(cluster.node(2)).open(&first.room).await;

    first.expect_closed().await;
    second.send("other tab").await;
    second.expect_message("Ana", "other tab").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_room_closes_for_members_on_every_node_when_its_lifetime_runs_out() {
    let cluster = Cluster::start_with(3, &[("ROOM_LIFETIME", "1")]).await;
    let mut ana = cluster.node(0).guest("Ana").await.join().await;
    let mut bo = cluster.node(1).guest("Bo").await.join().await;
    assert_eq!(bo.room, ana.room);

    ana.expect("room_closed").await;
    bo.expect("room_closed").await;
}
